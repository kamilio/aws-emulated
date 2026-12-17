use super::*;
use data::Rows;
use rusqlite::types::{Value as SqlValue, ValueRef};
use sqlparser::{
    ast::{
        self, Expr, FunctionArg, FunctionArgExpr, FunctionArguments, LimitClause, SelectItem,
        SetExpr, Statement, TableFactor,
    },
    dialect::GenericDialect,
    parser::Parser,
};
fn unsupported() -> Error {
    Error::unsupported("S3 Select SQL construct")
}
fn quote(value: &str) -> String {
    format!("\"{}\"", value.replace('"', "\"\""))
}
struct Compiler<'a> {
    columns: &'a [String],
    alias: String,
    bindings: Vec<SqlValue>,
    aggregate: bool,
    inside_aggregate: bool,
    plain_column: bool,
}
impl Compiler<'_> {
    fn column(&self, identifier: &ast::Ident) -> Result<usize, Error> {
        let found = self
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| {
                if identifier.quote_style.is_some() {
                    **c == identifier.value
                } else {
                    c.eq_ignore_ascii_case(&identifier.value)
                }
            })
            .collect::<Vec<_>>();
        if found.len() != 1 {
            return Err(failure(
                "InvalidColumnReference",
                format!("Unknown or ambiguous column {}", identifier.value),
            ));
        }
        Ok(found[0].0)
    }
    fn expr(&mut self, expr: &Expr) -> Result<String, Error> {
        Ok(match expr {
            Expr::Identifier(id) => {
                self.plain_column |= !self.inside_aggregate;
                format!("json_extract(c{},'$')", self.column(id)?)
            }
            Expr::CompoundIdentifier(ids)
                if ids.len() == 2 && ids[0].value.eq_ignore_ascii_case(&self.alias) =>
            {
                self.plain_column |= !self.inside_aggregate;
                format!("json_extract(c{},'$')", self.column(&ids[1])?)
            }
            Expr::Value(value) => {
                let value = match &value.value {
                    ast::Value::Number(v, _) => v
                        .parse::<i64>()
                        .map(SqlValue::Integer)
                        .or_else(|_| v.parse::<f64>().map(SqlValue::Real))
                        .map_err(|_| failure("InvalidDataType", "Invalid SQL number"))?,
                    ast::Value::SingleQuotedString(v) => SqlValue::Text(v.clone()),
                    ast::Value::Boolean(v) => SqlValue::Integer(i64::from(*v)),
                    ast::Value::Null => SqlValue::Null,
                    _ => return Err(unsupported()),
                };
                self.bindings.push(value);
                format!("?{}", self.bindings.len())
            }
            Expr::Nested(v) => format!("({})", self.expr(v)?),
            Expr::BinaryOp { left, op, right } => {
                use ast::BinaryOperator::*;
                if !matches!(
                    op,
                    Plus | Minus
                        | Multiply
                        | Divide
                        | Modulo
                        | Eq
                        | NotEq
                        | Lt
                        | LtEq
                        | Gt
                        | GtEq
                        | And
                        | Or
                ) {
                    return Err(unsupported());
                }
                let left = self.expr(left)?;
                let right = self.expr(right)?;
                if matches!(op, Plus | Minus | Multiply | Divide | Modulo) {
                    format!("(s3_number({left}) {op} s3_number({right}))")
                } else {
                    format!("({left} {op} {right})")
                }
            }
            Expr::UnaryOp { op, expr } => {
                if !matches!(
                    op,
                    ast::UnaryOperator::Plus | ast::UnaryOperator::Minus | ast::UnaryOperator::Not
                ) {
                    return Err(unsupported());
                }
                format!("({op} {})", self.expr(expr)?)
            }
            Expr::IsNull(v) => format!("({} IS NULL)", self.expr(v)?),
            Expr::IsNotNull(v) => format!("({} IS NOT NULL)", self.expr(v)?),
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => format!(
                "({} {}BETWEEN {} AND {})",
                self.expr(expr)?,
                if *negated { "NOT " } else { "" },
                self.expr(low)?,
                self.expr(high)?
            ),
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let value = self.expr(expr)?;
                let list = list
                    .iter()
                    .map(|v| self.expr(v))
                    .collect::<Result<Vec<_>, _>>()?;
                format!(
                    "({value} {}IN ({}))",
                    if *negated { "NOT " } else { "" },
                    list.join(",")
                )
            }
            Expr::Like {
                expr,
                pattern,
                negated,
                any: false,
                escape_char: None,
            } => format!(
                "({} {}LIKE {})",
                self.expr(expr)?,
                if *negated { "NOT " } else { "" },
                self.expr(pattern)?
            ),
            Expr::Cast {
                kind: ast::CastKind::Cast,
                expr,
                data_type,
                format: None,
            } => {
                let kind = match data_type.to_string().as_str() {
                    "INT" | "INTEGER" | "BIGINT" => "INT",
                    "FLOAT" | "DOUBLE" | "REAL" => "FLOAT",
                    "STRING" | "VARCHAR" => "STRING",
                    _ => return Err(unsupported()),
                };
                format!("s3_cast({},'{kind}')", self.expr(expr)?)
            }
            Expr::Function(function) => {
                let name = function.name.to_string().to_ascii_uppercase();
                if !matches!(
                    name.as_str(),
                    "COUNT"
                        | "SUM"
                        | "AVG"
                        | "MIN"
                        | "MAX"
                        | "LOWER"
                        | "UPPER"
                        | "CHAR_LENGTH"
                        | "CHARACTER_LENGTH"
                        | "COALESCE"
                        | "NULLIF"
                        | "ABS"
                ) || function.filter.is_some()
                    || function.over.is_some()
                    || function.null_treatment.is_some()
                    || !function.within_group.is_empty()
                    || !matches!(function.parameters, FunctionArguments::None)
                    || function.uses_odbc_syntax
                {
                    return Err(unsupported());
                }
                let FunctionArguments::List(arguments) = &function.args else {
                    return Err(unsupported());
                };
                if arguments.duplicate_treatment.is_some() || !arguments.clauses.is_empty() {
                    return Err(unsupported());
                }
                let aggregate = matches!(name.as_str(), "COUNT" | "SUM" | "AVG" | "MIN" | "MAX");
                if aggregate && self.inside_aggregate {
                    return Err(unsupported());
                }
                let previous = self.inside_aggregate;
                self.inside_aggregate |= aggregate;
                self.aggregate |= aggregate;
                let args = arguments
                    .args
                    .iter()
                    .map(|arg| match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => self.expr(expr),
                        FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if name == "COUNT" => {
                            Ok("*".into())
                        }
                        _ => Err(unsupported()),
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                self.inside_aggregate = previous;
                let args = if matches!(name.as_str(), "SUM" | "AVG") {
                    args.into_iter()
                        .map(|v| format!("s3_number({v})"))
                        .collect::<Vec<_>>()
                } else {
                    args
                };
                format!(
                    "{}({})",
                    if matches!(name.as_str(), "CHAR_LENGTH" | "CHARACTER_LENGTH") {
                        "LENGTH"
                    } else {
                        &name
                    },
                    args.join(",")
                )
            }
            _ => return Err(unsupported()),
        })
    }
}
fn query_error(error: rusqlite::Error) -> Error {
    failure("EvaluatorInvalidArguments", error.to_string())
}
pub(super) fn run(expression: &str, input: &Rows) -> Result<Rows, Error> {
    let statements = Parser::parse_sql(&GenericDialect {}, expression)
        .map_err(|e| failure("ParseUnexpectedToken", e.to_string()))?;
    let [Statement::Query(query)] = statements.as_slice() else {
        return Err(unsupported());
    };
    if query.with.is_some()
        || query.order_by.is_some()
        || query.fetch.is_some()
        || !query.locks.is_empty()
        || query.for_clause.is_some()
        || query.settings.is_some()
        || query.format_clause.is_some()
        || !query.pipe_operators.is_empty()
    {
        return Err(unsupported());
    }
    let SetExpr::Select(select) = query.body.as_ref() else {
        return Err(unsupported());
    };
    if select.distinct.is_some()
        || select.top.is_some()
        || select.exclude.is_some()
        || select.into.is_some()
        || !select.lateral_views.is_empty()
        || select.prewhere.is_some()
        || !matches!(&select.group_by,ast::GroupByExpr::Expressions(v,m) if v.is_empty() && m.is_empty())
        || !select.cluster_by.is_empty()
        || !select.distribute_by.is_empty()
        || !select.sort_by.is_empty()
        || select.having.is_some()
        || !select.named_window.is_empty()
        || select.qualify.is_some()
        || select.value_table_mode.is_some()
        || select.connect_by.is_some()
    {
        return Err(unsupported());
    }
    let [table] = select.from.as_slice() else {
        return Err(unsupported());
    };
    if !table.joins.is_empty() {
        return Err(unsupported());
    }
    let TableFactor::Table {
        name,
        alias,
        args: None,
        ..
    } = &table.relation
    else {
        return Err(unsupported());
    };
    if !name.to_string().eq_ignore_ascii_case("S3Object")
        || alias.as_ref().is_some_and(|v| !v.columns.is_empty())
    {
        return Err(unsupported());
    }
    let plain = format!(
        "{name}{}",
        alias
            .as_ref()
            .map(|v| format!(" AS {}", v.name))
            .unwrap_or_default()
    );
    if table.relation.to_string() != plain {
        return Err(unsupported());
    }
    let mut compiler = Compiler {
        columns: &input.columns,
        alias: alias
            .as_ref()
            .map(|v| v.name.value.clone())
            .unwrap_or("S3Object".into()),
        bindings: Vec::new(),
        aggregate: false,
        inside_aggregate: false,
        plain_column: false,
    };
    let mut columns = Vec::new();
    let mut projection = Vec::new();
    let mut direct = Vec::new();
    for item in &select.projection {
        match item {
            SelectItem::Wildcard(options) if options.to_string().is_empty() => {
                compiler.plain_column |= !input.columns.is_empty();
                direct.extend(vec![true; input.columns.len()]);
                columns.extend(input.columns.clone());
                projection.extend((0..input.columns.len()).map(|i| format!("c{i}")));
            }
            SelectItem::QualifiedWildcard(name, options)
                if name.to_string().eq_ignore_ascii_case(&compiler.alias)
                    && options.to_string().is_empty() =>
            {
                compiler.plain_column |= !input.columns.is_empty();
                direct.extend(vec![true; input.columns.len()]);
                columns.extend(input.columns.clone());
                projection.extend((0..input.columns.len()).map(|i| format!("c{i}")));
            }
            SelectItem::UnnamedExpr(expr) => {
                let generated = compiler.expr(expr)?;
                let raw = matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
                direct.push(raw);
                projection.push(if raw {
                    format!(
                        "c{}",
                        compiler.column(match expr {
                            Expr::Identifier(id) => id,
                            Expr::CompoundIdentifier(ids) => ids.last().unwrap(),
                            _ => unreachable!(),
                        })?
                    )
                } else {
                    generated
                });
                columns.push(match expr {
                    Expr::Identifier(v) => v.value.clone(),
                    Expr::CompoundIdentifier(v) => v.last().unwrap().value.clone(),
                    _ => format!("_{}", columns.len() + 1),
                });
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let generated = compiler.expr(expr)?;
                let raw = matches!(expr, Expr::Identifier(_) | Expr::CompoundIdentifier(_));
                direct.push(raw);
                projection.push(if raw {
                    format!(
                        "c{}",
                        compiler.column(match expr {
                            Expr::Identifier(id) => id,
                            Expr::CompoundIdentifier(ids) => ids.last().unwrap(),
                            _ => unreachable!(),
                        })?
                    )
                } else {
                    generated
                });
                columns.push(alias.value.clone());
            }
            _ => return Err(unsupported()),
        }
    }
    if compiler.aggregate && compiler.plain_column {
        return Err(failure(
            "EvaluatorInvalidArguments",
            "Aggregate and nonaggregate columns cannot be mixed",
        ));
    }
    if columns.len() > 1000 {
        return Err(failure("OverMaxColumn", "Too many output columns"));
    }
    if projection.is_empty() {
        projection.push("NULL".into());
    }
    let mut sql = format!("SELECT {} FROM records", projection.join(","));
    if let Some(filter) = &select.selection {
        sql.push_str(&format!(" WHERE {}", compiler.expr(filter)?));
    }
    if let Some(limit) = &query.limit_clause {
        let LimitClause::LimitOffset {
            limit: Some(Expr::Value(value)),
            offset: None,
            limit_by,
        } = limit
        else {
            return Err(unsupported());
        };
        let ast::Value::Number(number, _) = &value.value else {
            return Err(unsupported());
        };
        if !limit_by.is_empty() {
            return Err(unsupported());
        }
        let n = number
            .parse::<u64>()
            .map_err(|_| failure("InvalidRequest", "LIMIT must be a nonnegative integer"))?;
        sql.push_str(&format!(" LIMIT {n}"));
    }
    let mut db = Connection::open_in_memory()?;
    db.execute_batch("PRAGMA case_sensitive_like=ON;")?;
    db.create_scalar_function(
        "s3_cast",
        2,
        rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| {
            let value = ctx.get_raw(0);
            let kind = ctx.get::<String>(1)?;
            if value == ValueRef::Null {
                return Ok(SqlValue::Null);
            }
            let string = match value {
                ValueRef::Text(v) => std::str::from_utf8(v).unwrap_or("").to_owned(),
                ValueRef::Integer(v) => v.to_string(),
                ValueRef::Real(v) => v.to_string(),
                _ => String::new(),
            };
            let fail = || {
                rusqlite::Error::UserFunctionError(
                    std::io::Error::other("Invalid CAST value").into(),
                )
            };
            match kind.as_str() {
                "INT" => string
                    .trim()
                    .parse::<i64>()
                    .map(SqlValue::Integer)
                    .map_err(|_| fail()),
                "FLOAT" => string
                    .trim()
                    .parse::<f64>()
                    .ok()
                    .filter(|v| v.is_finite())
                    .map(SqlValue::Real)
                    .ok_or_else(fail),
                _ => Ok(SqlValue::Text(string)),
            }
        },
    )?;
    db.create_scalar_function(
        "s3_number",
        1,
        rusqlite::functions::FunctionFlags::SQLITE_DETERMINISTIC,
        |ctx| match ctx.get_raw(0) {
            ValueRef::Null => Ok(SqlValue::Null),
            ValueRef::Integer(v) => Ok(SqlValue::Integer(v)),
            ValueRef::Real(v) => Ok(SqlValue::Real(v)),
            _ => Err(rusqlite::Error::UserFunctionError(
                std::io::Error::other("Numeric expression requires a number; use CAST").into(),
            )),
        },
    )?;
    let count = input.columns.len().max(1);
    db.execute_batch(&format!(
        "CREATE TABLE records({})",
        (0..count)
            .map(|i| format!("{}", quote(&format!("c{i}"))))
            .collect::<Vec<_>>()
            .join(",")
    ))?;
    let tx = db.transaction()?;
    {
        let mut insert = tx.prepare(&format!(
            "INSERT INTO records VALUES({})",
            vec!["?"; count].join(",")
        ))?;
        for row in &input.values {
            let values = row
                .iter()
                .map(|v| SqlValue::Text(v.to_string()))
                .collect::<Vec<_>>();
            insert.execute(rusqlite::params_from_iter(if values.is_empty() {
                vec![SqlValue::Null]
            } else {
                values
            }))?;
        }
    }
    tx.commit()?;
    let mut stmt = db.prepare(&sql).map_err(query_error)?;
    let mut result = stmt
        .query(rusqlite::params_from_iter(compiler.bindings))
        .map_err(query_error)?;
    let mut values = Vec::new();
    let mut size = 0;
    while let Some(row) = result.next().map_err(query_error)? {
        let mut value = Vec::new();
        for index in 0..columns.len() {
            value.push(match row.get_ref(index)? {
                ValueRef::Null => Value::Null,
                ValueRef::Integer(v) => json!(v),
                ValueRef::Real(v) => json!(v),
                ValueRef::Text(v) if direct[index] => serde_json::from_slice(v)?,
                ValueRef::Text(v) => Value::String(
                    String::from_utf8(v.to_vec())
                        .map_err(|_| failure("InvalidDataType", "Invalid UTF-8 result"))?,
                ),
                _ => return Err(unsupported()),
            });
        }
        size += serde_json::to_vec(&value)?.len();
        if size > super::MAX_BYTES {
            return Err(Error::unsupported("S3 Select local result limit (64 MiB)"));
        }
        if (values.len() + 1) * columns.len() > 2_000_000 {
            return Err(Error::unsupported("S3 Select local result cell limit"));
        }
        values.push(value);
    }
    Ok(Rows { columns, values })
}
