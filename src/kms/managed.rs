use super::{Context, Error, Value, arn, json, now, params, random};
use rusqlite::Connection;
use std::collections::BTreeSet;

const KEYS: &[(&str, &str)] = &[
    (
        "alias/aws/elasticfilesystem",
        "Default master key that protects my EFS file systems when no other key is defined",
    ),
    (
        "alias/aws/kinesisvideo",
        "Default master key that protects my Kinesis Video streams when no other key is defined",
    ),
    (
        "alias/aws/glue",
        "Default master key that protects my Glue data when no other key is defined",
    ),
    (
        "alias/aws/acm",
        "Default master key that protects my ACM private keys when no other key is defined",
    ),
    (
        "alias/aws/ebs",
        "Default master key that protects my EBS volumes when no other key is defined",
    ),
    (
        "alias/aws/s3",
        "Default master key that protects my S3 objects when no other key is defined",
    ),
    (
        "alias/aws/sqs",
        "Default master key that protects my SQS queues when no other key is defined",
    ),
    (
        "alias/aws/sns",
        "Default master key that protects my SNS data when no other key is defined",
    ),
    (
        "alias/aws/ses",
        "Default master key that protects my SES messages when no other key is defined",
    ),
    (
        "alias/aws/ssm",
        "Default master key that protects my Systems Manager data when no other key is defined",
    ),
    (
        "alias/aws/redshift",
        "Default master key that protects my Redshift clusters when no other key is defined",
    ),
    (
        "alias/aws/codeartifact",
        "Default master key that protects my CodeArtifact packages when no other key is defined",
    ),
    (
        "alias/aws/rds",
        "Default master key that protects my RDS database volumes when no other key is defined",
    ),
    (
        "alias/aws/dynamodb",
        "Default master key that protects my DynamoDB table storage when no other key is defined",
    ),
    (
        "alias/aws/lambda",
        "Default master key that protects my Lambda functions when no other key is defined",
    ),
    (
        "alias/aws/secretsmanager",
        "Default master key that protects my Secrets Manager secrets when no other key is defined",
    ),
    (
        "alias/aws/es",
        "Default master key that protects my OpenSearch domains when no other key is defined",
    ),
    (
        "alias/aws/kinesis",
        "Default master key that protects my Kinesis data when no other key is defined",
    ),
    (
        "alias/aws/kafka",
        "Default master key that protects my MSK clusters when no other key is defined",
    ),
    (
        "alias/aws/backup",
        "Default master key that protects my AWS Backup data when no other key is defined",
    ),
    (
        "alias/aws/ecr",
        "Default master key that protects my ECR images when no other key is defined",
    ),
    (
        "alias/aws/fsx",
        "Default master key that protects my FSx file systems when no other key is defined",
    ),
    (
        "alias/aws/dms",
        "Default master key that protects my DMS replication instance storage when no other key is defined",
    ),
    (
        "alias/aws/codecommit",
        "Default master key that protects my CodeCommit repositories when no other key is defined",
    ),
    (
        "alias/aws/workspaces",
        "Default master key that protects my WorkSpaces volumes when no other key is defined",
    ),
];

pub(super) fn unbound_aliases(
    db: &Connection,
    ctx: &Context,
    after: &str,
) -> Result<Vec<(String, Value)>, Error> {
    let mut statement = db.prepare("SELECT name FROM kms_aliases WHERE account=?1 AND region=?2 AND name>='alias/aws/' AND name<'alias/aws0'")?;
    let existing = statement
        .query_map(params![ctx.account, ctx.region], |r| r.get::<_, String>(0))?
        .collect::<Result<BTreeSet<_>, _>>()?;
    // AWS exposes predefined aliases before they acquire key material. Listing
    // them must not create keys or change already materialized managed aliases.
    Ok(KEYS.iter().filter(|(alias, _)| *alias > after && !existing.contains(*alias))
        .map(|(alias, _)| (alias.to_string(), json!({"AliasName":alias,"AliasArn":arn(ctx,"alias",alias.trim_start_matches("alias/"))})))
        .collect())
}

pub(super) fn create(db: &Connection, ctx: &Context, alias: &str) -> Result<Option<String>, Error> {
    let Some((_, description)) = KEYS.iter().find(|(name, _)| *name == alias) else {
        return Ok(None);
    };
    let service = alias.trim_start_matches("alias/aws/");
    let id = uuid::Uuid::new_v4().to_string();
    let key_arn = arn(ctx, "key", &id);
    let created = now();
    let metadata = json!({"AWSAccountId":ctx.account,"KeyId":id,"Arn":key_arn,"CreationDate":created,"Enabled":true,"Description":description,"KeyUsage":"ENCRYPT_DECRYPT","KeyState":"Enabled","Origin":"AWS_KMS","KeyManager":"AWS","CustomerMasterKeySpec":"SYMMETRIC_DEFAULT","KeySpec":"SYMMETRIC_DEFAULT","EncryptionAlgorithms":["SYMMETRIC_DEFAULT"],"MultiRegion":false});
    let suffix = if ctx.partition() == "aws-cn" {
        "amazonaws.com.cn"
    } else {
        "amazonaws.com"
    };
    let via_service = if service == "ebs" { "ec2" } else { service };
    let policy = json!({"Version":"2012-10-17","Id":format!("auto-{service}-1"),"Statement":[{"Sid":format!("Allow access through {}", service.to_uppercase()),"Effect":"Allow","Principal":{"AWS":"*"},"Action":["kms:Encrypt","kms:Decrypt","kms:ReEncrypt*","kms:GenerateDataKey*","kms:DescribeKey"],"Resource":"*","Condition":{"StringEquals":{"kms:CallerAccount":ctx.account,"kms:ViaService":format!("{via_service}.{}.{suffix}",ctx.region)}}},{"Sid":"Allow account metadata access","Effect":"Allow","Principal":{"AWS":format!("arn:{}:iam::{}:root",ctx.partition(),ctx.account)},"Action":["kms:Describe*","kms:Get*","kms:List*"],"Resource":"*"}]}).to_string();
    let material = random(32)?;
    db.execute_batch("SAVEPOINT kms_managed_key")?;
    let result = (|| {
        db.execute("INSERT INTO kms_keys(id,account,region,metadata,material,policy,tags,rotation) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)", params![id,ctx.account,ctx.region,metadata.to_string(),material,policy,"{}",json!({"KeyRotationEnabled":true,"RotationPeriodInDays":365,"NextRotationDate":created+365.*86400.}).to_string()])?;
        db.execute("INSERT INTO kms_aliases(account,region,name,key_id,created,modified) VALUES(?1,?2,?3,?4,?5,?5)",params![ctx.account,ctx.region,alias,id,created])?;
        db.execute_batch("RELEASE SAVEPOINT kms_managed_key")?;
        Ok(Some(id))
    })();
    if result.is_err() {
        let _ = db.execute_batch(
            "ROLLBACK TO SAVEPOINT kms_managed_key; RELEASE SAVEPOINT kms_managed_key",
        );
    }
    result
}
