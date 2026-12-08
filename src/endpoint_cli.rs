use crate::local::{Args as Local, Result};
use serde_json::json;

#[derive(clap::Args)]
pub(crate) struct Args {
    #[command(flatten)]
    local: Local,
    #[command(subcommand)]
    command: Command,
}

#[derive(clap::Subcommand)]
enum Command {
    /// Print the host-accessible URL for an AWS workload endpoint.
    Resolve { url: String },
    /// Connect an external PrivateLink service to a local process.
    Register {
        #[arg(long)]
        service_name: String,
        #[arg(long)]
        target: String,
        #[arg(long)]
        port: u16,
    },
}

pub(crate) async fn run(args: Args) -> Result<()> {
    let client = args.local.client(match &args.command {
        Command::Resolve { .. } => "ecs",
        Command::Register { .. } => "ec2",
    })?;
    match args.command {
        Command::Resolve { url } => {
            let result = client
                .json("ecs", "AwsEmulatedEcs.ResolveEndpoint", json!({"Url":url}))
                .await?;
            println!("{}", result["Url"].as_str().ok_or("Missing resolved URL")?);
        }
        Command::Register {
            service_name,
            target,
            port,
        } => {
            client
                .json(
                    "ec2",
                    "AwsEmulatedEc2.RegisterMockVpcEndpointService",
                    json!({"ServiceName":service_name,"Target":target,"Port":port}),
                )
                .await?;
        }
    }
    Ok(())
}
