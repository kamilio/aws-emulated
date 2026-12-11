//! Local ECS service lifecycle, using the normal ECS API and task stop grace.
use crate::local::{Args as Local, Client, Result};
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Duration};

#[derive(clap::Args)]
pub(crate) struct Args {
    #[command(flatten)]
    local: Local,
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Args)]
struct Services {
    #[arg(long)]
    cluster: String,
    #[arg(long = "service")]
    services: Vec<String>,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Scale selected services and wait for running tasks and optional HTTP health.
    Start {
        #[command(flatten)]
        services: Services,
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..))]
        count: u32,
        #[arg(long)]
        ready_url: Option<String>,
        #[arg(long, default_value_t = 900)]
        timeout: u64,
    },
    /// Scale selected services to zero, explicitly stop their protected tasks, and drain.
    Stop {
        #[command(flatten)]
        services: Services,
        /// Drain the entire dedicated cluster, including standalone bootstrap tasks.
        #[arg(long, conflicts_with = "services")]
        all: bool,
        // Allow target deregistration, container stop grace and runtime reconciliation.
        #[arg(long, default_value_t = 600)]
        timeout: u64,
    },
}

async fn call(client: &Client, action: &str, input: Value) -> Result<Value> {
    client
        .json(
            "ecs",
            &format!("AmazonEC2ContainerServiceV20141113.{action}"),
            input,
        )
        .await
}

async fn describe(client: &Client, services: &Services) -> Result<Vec<Value>> {
    let mut result = Vec::new();
    for batch in services.services.chunks(10) {
        let response = call(
            client,
            "DescribeServices",
            json!({"cluster":services.cluster,"services":batch}),
        )
        .await?;
        if response["failures"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            return Err(format!("Cannot describe ECS services: {}", response["failures"]).into());
        }
        let found = response["services"]
            .as_array()
            .ok_or("Missing ECS services")?;
        if found.len() != batch.len() {
            return Err("ECS service not found".into());
        }
        result.extend(found.iter().cloned());
    }
    Ok(result)
}

async fn tasks(client: &Client, services: &Services, all: bool) -> Result<BTreeSet<String>> {
    let mut tasks = BTreeSet::new();
    let names = if all {
        vec![None]
    } else {
        services.services.iter().map(Some).collect()
    };
    for service in names {
        for desired in ["RUNNING", "STOPPED"] {
            let mut input =
                json!({"cluster":services.cluster,"desiredStatus":desired,"maxResults":100});
            if let Some(service) = service {
                input["serviceName"] = json!(service);
            }
            loop {
                let page = call(client, "ListTasks", input.clone()).await?;
                for task in page["taskArns"].as_array().ok_or("Missing task ARNs")? {
                    tasks.insert(task.as_str().ok_or("Invalid task ARN")?.to_owned());
                }
                if let Some(token) = page.get("nextToken").filter(|t| t.is_string()) {
                    input["nextToken"] = token.clone();
                } else {
                    break;
                }
            }
        }
    }
    // desiredStatus=STOPPED includes tasks whose processes are still draining.
    let arns: Vec<_> = tasks.iter().cloned().collect();
    for task in describe_tasks(client, &services.cluster, &arns).await? {
        if task["lastStatus"] == "STOPPED" {
            tasks.remove(task["taskArn"].as_str().ok_or("Missing task ARN")?);
        }
    }
    Ok(tasks)
}

async fn describe_tasks(client: &Client, cluster: &str, arns: &[String]) -> Result<Vec<Value>> {
    let mut tasks = Vec::new();
    for batch in arns.chunks(100) {
        let response = call(
            client,
            "DescribeTasks",
            json!({"cluster":cluster,"tasks":batch}),
        )
        .await?;
        if response["failures"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
        {
            return Err(format!("Cannot describe stopping tasks: {}", response["failures"]).into());
        }
        let found = response["tasks"]
            .as_array()
            .ok_or("Missing stopping tasks")?;
        if found.len() != batch.len() {
            return Err("Stopping task not found".into());
        }
        tasks.extend(found.iter().cloned());
    }
    Ok(tasks)
}

async fn scale(client: &Client, services: &Services, count: u32) -> Result<()> {
    for service in &services.services {
        call(
            client,
            "UpdateService",
            json!({"cluster":services.cluster,"service":service,"desiredCount":count}),
        )
        .await?;
    }
    Ok(())
}

pub(crate) async fn run(args: Args) -> Result<()> {
    let client = args.local.client("ecs")?;
    match args.command {
        Command::Start {
            services,
            count,
            ready_url,
            timeout,
        } => {
            if services.services.is_empty() {
                return Err("Select at least one --service".into());
            }
            describe(&client, &services).await?;
            scale(&client, &services, count).await?;
            eprintln!("Waiting for ECS services: {}", services.services.join(", "));
            let wait = async {
                loop {
                    let status = describe(&client, &services).await?;
                    let mut ready = status
                        .iter()
                        .all(|s| s["runningCount"].as_u64().unwrap_or(0) >= count as u64);
                    if let Some(url) = &ready_url {
                        ready &= client
                            .http
                            .get(url)
                            .timeout(Duration::from_secs(2))
                            .send()
                            .await
                            .is_ok_and(|r| r.status().is_success());
                    }
                    if ready {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(timeout), wait)
                .await
                .map_err(|_| "ECS services did not become ready before the timeout")?
        }
        Command::Stop {
            mut services,
            all,
            timeout,
        } => {
            if all {
                let mut input = json!({"cluster":services.cluster,"maxResults":100});
                loop {
                    let page = call(&client, "ListServices", input.clone()).await?;
                    for arn in page["serviceArns"]
                        .as_array()
                        .ok_or("Missing service ARNs")?
                    {
                        services
                            .services
                            .push(arn.as_str().ok_or("Invalid service ARN")?.to_owned());
                    }
                    if let Some(token) = page.get("nextToken").filter(|t| t.is_string()) {
                        input["nextToken"] = token.clone();
                    } else {
                        break;
                    }
                }
            } else if services.services.is_empty() {
                return Err("Select --service or --all".into());
            }
            describe(&client, &services).await?;
            let mut stopping = tasks(&client, &services, all).await?;
            scale(&client, &services, 0).await?;
            stopping.extend(tasks(&client, &services, all).await?);
            for task in &stopping {
                call(
                    &client,
                    "StopTask",
                    json!({"cluster":services.cluster,"task":task,"reason":"Local stack shutdown"}),
                )
                .await?;
            }
            let wait = async {
                loop {
                    // A workflow retry can launch another task while the original
                    // tasks drain. Keep the selected scope empty, not just the snapshot.
                    let active = tasks(&client, &services, all).await?;
                    if active.is_empty() {
                        return Ok(());
                    }
                    for task in active.difference(&stopping) {
                        call(&client, "StopTask", json!({"cluster":services.cluster,"task":task,"reason":"Local stack shutdown"})).await?;
                    }
                    stopping.extend(active);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(timeout), wait)
                .await
                .map_err(|_| "ECS tasks exceeded their shutdown deadline")?
        }
    }
}
