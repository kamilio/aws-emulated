use rusqlite::Connection;
use std::{
    path::Path,
    sync::{Mutex, MutexGuard},
};

pub struct Store {
    #[cfg(feature = "servicediscovery")]
    pub(crate) discovery_limits: Mutex<crate::servicediscovery::limits::Limits>,
    #[cfg(feature = "cloudfront")]
    pub(crate) edge_cache: std::sync::Arc<Mutex<crate::cloudfront::cache::Cache>>,
    #[cfg(feature = "apigatewayv2")]
    pub(crate) gateway_connections: crate::apigatewayv2::connections::Registry,
    #[cfg(feature = "logs")]
    pub(crate) logs_live_sessions: Mutex<std::collections::HashMap<(String, String), usize>>,
    #[cfg(feature = "eventbridgev2")]
    pub(crate) eventbridgev2_inflight: Mutex<std::collections::HashSet<String>>,
    #[cfg(feature = "eks")]
    pub(crate) eks_native: std::sync::atomic::AtomicBool,
    #[cfg(feature = "msk")]
    pub(crate) msk_pipe_inflight: Mutex<std::collections::HashSet<String>>,
    #[cfg(feature = "pipes")]
    pub(crate) pipes_inflight: Mutex<std::collections::HashSet<String>>,
    #[cfg(all(feature = "eks", feature = "discovery"))]
    pub(crate) eks_networks: tokio::sync::Mutex<()>,
    #[cfg(all(feature = "eks", feature = "discovery"))]
    pub(crate) eks_scaling: tokio::sync::Mutex<()>,
    #[cfg(all(feature = "ecs", feature = "discovery"))]
    pub(crate) ecs_balancers: tokio::sync::Mutex<()>,
    #[cfg(all(feature = "ecs", feature = "discovery"))]
    pub(crate) ecs_roles: tokio::sync::Mutex<()>,
    #[cfg(any(feature = "autoscaling", feature = "eks"))]
    pub autoscaling_targets: tokio::sync::Mutex<()>,
    #[cfg(all(feature = "applicationautoscaling", feature = "discovery"))]
    pub(crate) application_scaling_roles: tokio::sync::Mutex<()>,
    #[cfg(feature = "kinesis")]
    pub(crate) kinesis_shutting_down: std::sync::atomic::AtomicBool,
    #[cfg(feature = "ec2")]
    pub ec2_operations: tokio::sync::Mutex<()>,
    #[cfg(all(feature = "apigatewayv2", feature = "discovery"))]
    pub(crate) gateway_networks: tokio::sync::Mutex<()>,
    #[cfg(feature = "route53resolver")]
    pub(crate) resolver_operations: tokio::sync::Mutex<()>,
    connection: Mutex<Connection>,
    _lock: std::fs::File,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self, Box<dyn std::error::Error>> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let lock = std::fs::File::options()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(path.with_added_extension("lock"))?;
        lock.try_lock()
            .map_err(|error| format!("State is already in use or cannot be locked: {error}"))?;
        let connection = Connection::open(path)?;
        connection.pragma_update(None, "journal_mode", "WAL")?;
        connection.pragma_update(None, "foreign_keys", true)?;
        connection.busy_timeout(std::time::Duration::from_secs(5))?;
        #[cfg(all(feature = "discovery", any(feature="ec2", feature="route53", feature="ecs", feature="eks")))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS dns_resolver_owners(account TEXT NOT NULL,region TEXT NOT NULL,vpc TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(account,region,vpc));
            CREATE TABLE IF NOT EXISTS dns_route53_bindings(account TEXT NOT NULL,region TEXT NOT NULL,vpc TEXT NOT NULL,PRIMARY KEY(account,region,vpc));")?;
        #[cfg(feature = "eventbridgev2")]
        crate::eventbridgev2::migrate(&connection)?;
        #[cfg(feature = "aps")]
        crate::aps::migrate(&connection)?;
        #[cfg(feature = "efs")]
        crate::efs::migrate(&connection)?;
        #[cfg(feature = "resourcegroups")]
        crate::resourcegroups::migrate(&connection)?;
        #[cfg(feature = "cognitoidentity")]
        crate::cognitoidentity::migrate(&connection)?;
        #[cfg(feature = "servicequotas")]
        crate::servicequotas::migrate(&connection)?;
        #[cfg(feature = "rum")]
        crate::rum::migrate(&connection)?;
        #[cfg(feature = "oam")]
        crate::oam::migrate(&connection)?;
        #[cfg(feature = "route53resolver")]
        crate::route53resolver::schema(&connection)?;
        #[cfg(feature = "ec2")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ec2_resolver_networks(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner));")?;
        #[cfg(feature = "msk")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS msk_pipe_sources(reader TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, arn TEXT NOT NULL, request TEXT NOT NULL, document TEXT);")?;
        #[cfg(feature = "pipes")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS pipes(
            id TEXT NOT NULL UNIQUE,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
            document TEXT NOT NULL,bindings TEXT NOT NULL,next REAL NOT NULL DEFAULT 0,PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS pipe_batches(id TEXT PRIMARY KEY,pipe TEXT NOT NULL UNIQUE,
            account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS pipe_stream_shards(pipe TEXT NOT NULL REFERENCES pipes(id) ON DELETE CASCADE,
            shard TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(pipe,shard));
            CREATE TABLE IF NOT EXISTS pipe_log_events(id INTEGER PRIMARY KEY AUTOINCREMENT,
            account TEXT NOT NULL,region TEXT NOT NULL,log_group TEXT NOT NULL,log_stream TEXT NOT NULL,
            remote INTEGER NOT NULL,automatic INTEGER NOT NULL,event TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,available REAL NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS pipe_log_stream ON pipe_log_events(account,region,log_group,log_stream,id);")?;
        #[cfg(feature = "pipes")]
        {
            let tx = connection.unchecked_transaction()?;
            let owner = if cfg!(feature = "logs") {
                "local"
            } else {
                "remote"
            };
            tx.execute("UPDATE pipes SET bindings=json_set(bindings,'$.Logs',?1) WHERE json_type(bindings,'$.Logs') IS NULL",[owner])?;
            tx.execute("UPDATE pipe_batches SET document=json_set(document,'$.bindings.Logs',?1) WHERE json_type(document,'$.bindings.Logs') IS NULL",[owner])?;
            tx.execute("UPDATE pipe_stream_shards SET document=json_set(document,'$.pending.bindings.Logs',?1) WHERE json_type(document,'$.pending')='object' AND json_type(document,'$.pending.bindings.Logs') IS NULL",[owner])?;
            tx.commit()?;
        }
        #[cfg(any(feature="kinesis",feature="dynamodb"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS stream_source_pins(reader TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,request TEXT NOT NULL,snapshot TEXT);")?;
        #[cfg(feature = "cloudtrail")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS cloudtrail_trails(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL UNIQUE,document TEXT NOT NULL,tags TEXT NOT NULL,selectors TEXT NOT NULL,status TEXT NOT NULL,s3_owner TEXT NOT NULL,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS cloudtrail_stores(
                arn TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,tags TEXT NOT NULL,deleted REAL,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS cloudtrail_store_events(
                arn TEXT NOT NULL REFERENCES cloudtrail_stores(arn) ON DELETE CASCADE,
                id TEXT NOT NULL,region TEXT NOT NULL,time REAL NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(arn,region,id));
            CREATE INDEX IF NOT EXISTS cloudtrail_store_times ON cloudtrail_store_events(arn,time);
            CREATE TABLE IF NOT EXISTS cloudtrail_events(sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,time REAL NOT NULL,document TEXT NOT NULL,UNIQUE(account,region,id));
            CREATE INDEX IF NOT EXISTS cloudtrail_history ON cloudtrail_events(account,region,sequence DESC);
            CREATE INDEX IF NOT EXISTS cloudtrail_history_expiry ON cloudtrail_events(time);
            CREATE TABLE IF NOT EXISTS cloudtrail_receipts(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(account,region,id));
            CREATE INDEX IF NOT EXISTS cloudtrail_receipts_expiry ON cloudtrail_receipts(created);
            CREATE TABLE IF NOT EXISTS cloudtrail_deliveries(id TEXT PRIMARY KEY,trail TEXT NOT NULL REFERENCES cloudtrail_trails(id) ON DELETE CASCADE,account TEXT NOT NULL,region TEXT NOT NULL,event_region TEXT NOT NULL,destination TEXT NOT NULL,owner TEXT NOT NULL,key TEXT NOT NULL,body BLOB NOT NULL,retry_at REAL NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0);")?;
        #[cfg(feature = "cloudtrail")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudtrail_trails') WHERE name='logs_owner')", [], |r| r.get::<_, bool>(0))? {
                connection.execute("ALTER TABLE cloudtrail_trails ADD COLUMN logs_owner TEXT", [])?;
            }
            connection.execute_batch("CREATE TABLE IF NOT EXISTS cloudtrail_log_deliveries(
                id INTEGER PRIMARY KEY AUTOINCREMENT,trail TEXT NOT NULL REFERENCES cloudtrail_trails(id) ON DELETE CASCADE,
                account TEXT NOT NULL,region TEXT NOT NULL,group_arn TEXT NOT NULL,owner TEXT NOT NULL,
                stream TEXT NOT NULL,timestamp INTEGER NOT NULL,message TEXT NOT NULL,
                retry_at REAL NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0);
                CREATE INDEX IF NOT EXISTS cloudtrail_logs_due ON cloudtrail_log_deliveries(retry_at,id);")?;
        }
        #[cfg(feature = "resourcegroupstaggingapi")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS tagging_sources(service TEXT PRIMARY KEY,source TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS tagging_pages(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,action TEXT NOT NULL,request TEXT NOT NULL,last TEXT NOT NULL,expires INTEGER NOT NULL);")?;
        #[cfg(feature = "appconfigdata")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS appconfig_sessions(
            token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,expires REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS appconfig_sessions_expiry ON appconfig_sessions(expires);")?;
        #[cfg(feature = "appconfig")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS appconfig_owner(id INTEGER PRIMARY KEY CHECK(id=1),owner TEXT NOT NULL);
            INSERT OR IGNORE INTO appconfig_owner(id,owner) VALUES(1,lower(hex(randomblob(16))));")?;
        #[cfg(feature = "appconfig")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS appconfig_resources(
            account TEXT NOT NULL,region TEXT NOT NULL,path TEXT NOT NULL,parent TEXT,kind TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,sequence INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(account,region,path),FOREIGN KEY(account,region,parent) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS appconfig_extension_versions(
                account TEXT NOT NULL,region TEXT NOT NULL,extension TEXT NOT NULL,number INTEGER NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY(account,region,extension,number),
                FOREIGN KEY(account,region,extension) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS appconfig_extension_links(
                account TEXT NOT NULL,region TEXT NOT NULL,association TEXT NOT NULL,extension TEXT NOT NULL,version INTEGER NOT NULL,
                PRIMARY KEY(account,region,association),
                FOREIGN KEY(account,region,association) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE,
                FOREIGN KEY(account,region,extension,version) REFERENCES appconfig_extension_versions(account,region,extension,number));
            CREATE INDEX IF NOT EXISTS appconfig_extension_links_version ON appconfig_extension_links(account,region,extension,version);
            CREATE TABLE IF NOT EXISTS appconfig_runs(
                account TEXT NOT NULL,region TEXT NOT NULL,definition TEXT NOT NULL,run INTEGER NOT NULL,
                document TEXT NOT NULL,events TEXT NOT NULL,tags TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY(account,region,definition,run),
                FOREIGN KEY(account,region,definition) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE
            );
            CREATE UNIQUE INDEX IF NOT EXISTS appconfig_active_experiment_flags ON appconfig_runs(
                account,region,json_extract(document,'$.ExperimentDefinitionSnapshot.ApplicationId'),
                json_extract(document,'$.ExperimentDefinitionSnapshot.ConfigurationProfileId'),
                json_extract(document,'$.ExperimentDefinitionSnapshot.EnvironmentId'),
                json_extract(document,'$.ExperimentDefinitionSnapshot.FlagKey')
            ) WHERE json_extract(document,'$.Status')='RUNNING';
            CREATE TABLE IF NOT EXISTS appconfig_account_settings(
                account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS appconfig_resource_activity(
                account TEXT NOT NULL,region TEXT NOT NULL,path TEXT NOT NULL,created REAL NOT NULL,last_read REAL,
                PRIMARY KEY(account,region,path),
                FOREIGN KEY(account,region,path) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS appconfig_versions(account TEXT NOT NULL,region TEXT NOT NULL,profile TEXT NOT NULL,number INTEGER NOT NULL,document TEXT NOT NULL,content BLOB NOT NULL,
            PRIMARY KEY(account,region,profile,number),FOREIGN KEY(account,region,profile) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS appconfig_deployments(account TEXT NOT NULL,region TEXT NOT NULL,environment TEXT NOT NULL,number INTEGER NOT NULL,profile TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,
            PRIMARY KEY(account,region,environment,number),FOREIGN KEY(account,region,environment) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS appconfig_baking ON appconfig_deployments(account,region,environment)
                WHERE json_extract(document,'$.State')='BAKING';
            CREATE TABLE IF NOT EXISTS appconfig_active(account TEXT NOT NULL,region TEXT NOT NULL,environment TEXT NOT NULL,profile TEXT NOT NULL,version TEXT NOT NULL,
            PRIMARY KEY(account,region,environment,profile),FOREIGN KEY(account,region,environment) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE,
            FOREIGN KEY(account,region,profile) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);")?;
        #[cfg(feature = "appconfig")]
        {
            connection.execute_batch("CREATE TABLE IF NOT EXISTS appconfig_validator_owners(
                account TEXT NOT NULL,region TEXT NOT NULL,profile TEXT NOT NULL,arn TEXT NOT NULL,local INTEGER NOT NULL,
                PRIMARY KEY(account,region,profile,arn),FOREIGN KEY(account,region,profile) REFERENCES appconfig_resources(account,region,path) ON DELETE CASCADE);")?;
            let local = cfg!(feature = "lambda") || connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='lambda_functions')", [], |r| r.get::<_, bool>(0))?;
            connection.execute("INSERT OR IGNORE INTO appconfig_validator_owners(account,region,profile,arn,local)
                SELECT r.account,r.region,r.path,json_extract(v.value,'$.Content'),?1 FROM appconfig_resources r,json_each(r.document,'$.Validators') v
                WHERE r.kind='configurationprofile' AND json_extract(v.value,'$.Type')='LAMBDA'", [local])?;
        }
        #[cfg(feature = "eks")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS eks_scaling_tasks(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL UNIQUE,sequence INTEGER NOT NULL,result TEXT);
            CREATE TABLE IF NOT EXISTS eks_log_sources(container TEXT PRIMARY KEY,cluster TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,log_group TEXT NOT NULL,log_stream TEXT NOT NULL,cursors TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS eks_pod_log_files(node TEXT NOT NULL,file TEXT NOT NULL,container TEXT NOT NULL,offset INTEGER NOT NULL,seen TEXT NOT NULL,PRIMARY KEY(node,file));
            CREATE TABLE IF NOT EXISTS eks_pod_log_records(id INTEGER PRIMARY KEY,node TEXT NOT NULL,file TEXT NOT NULL,container TEXT NOT NULL,time TEXT NOT NULL,generation TEXT NOT NULL,offset INTEGER NOT NULL,stream TEXT NOT NULL,complete INTEGER NOT NULL,message BLOB NOT NULL,UNIQUE(node,file,offset));
            CREATE INDEX IF NOT EXISTS eks_pod_log_order ON eks_pod_log_records(node,container,generation,offset);
            CREATE TABLE IF NOT EXISTS eks_pod_log_pending(node TEXT NOT NULL,container TEXT NOT NULL,stream TEXT NOT NULL,time INTEGER NOT NULL,message BLOB NOT NULL,PRIMARY KEY(node,container,stream));
            CREATE TABLE IF NOT EXISTS eks_role_owners(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS eks_compute_owners(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS eks_networks(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS eks_remote_principals(arn TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS eks_fargate_profiles(
                account TEXT NOT NULL, region TEXT NOT NULL, cluster TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, internal TEXT NOT NULL, PRIMARY KEY(account,region,cluster,name),
                FOREIGN KEY(account,region,cluster) REFERENCES eks_clusters(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS eks_clusters(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS eks_updates(account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,id TEXT NOT NULL,token TEXT,request TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,cluster,id),UNIQUE(account,region,cluster,token),FOREIGN KEY(account,region,cluster) REFERENCES eks_clusters(account,region,name) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS eks_nodegroups(account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,region,cluster,name),FOREIGN KEY(account,region,cluster) REFERENCES eks_clusters(account,region,name) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS eks_nodegroup_nodes(account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,nodegroup TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,cluster,nodegroup,id),FOREIGN KEY(account,region,cluster,nodegroup) REFERENCES eks_nodegroups(account,region,cluster,name) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS eks_nodegroup_updates(account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,nodegroup TEXT NOT NULL,id TEXT NOT NULL,token TEXT,request TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,cluster,nodegroup,id),UNIQUE(account,region,cluster,nodegroup,token),FOREIGN KEY(account,region,cluster,nodegroup) REFERENCES eks_nodegroups(account,region,cluster,name) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS eks_access_entries(account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,principal TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,region,cluster,principal),FOREIGN KEY(account,region,cluster) REFERENCES eks_clusters(account,region,name) ON DELETE CASCADE);")?;
        #[cfg(feature = "eks")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('eks_log_sources') WHERE name='exports')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE eks_log_sources ADD COLUMN exports TEXT NOT NULL DEFAULT '{}'")?;
        }
        #[cfg(feature = "eks")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('eks_log_sources') WHERE name='pod_collected_at')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE eks_log_sources ADD COLUMN pod_collected_at REAL NOT NULL DEFAULT 0")?;
        }
        #[cfg(feature = "ecr")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ecr_repository_templates ( account TEXT NOT NULL,region TEXT NOT NULL,prefix TEXT NOT NULL,document TEXT NOT NULL, PRIMARY KEY(account,region,prefix));
            CREATE TABLE IF NOT EXISTS ecr_pull_through_rules (account TEXT NOT NULL,region TEXT NOT NULL,prefix TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,prefix));
            CREATE TABLE IF NOT EXISTS ecr_repositories (
            id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
            document TEXT NOT NULL,tags TEXT NOT NULL,policy TEXT,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS ecr_previews(repository INTEGER PRIMARY KEY REFERENCES ecr_repositories(id) ON DELETE CASCADE,policy TEXT NOT NULL,started REAL NOT NULL,results TEXT);
            CREATE TABLE IF NOT EXISTS ecr_storage(repository INTEGER NOT NULL,digest TEXT NOT NULL,archived REAL NOT NULL,activated REAL,PRIMARY KEY(repository,digest),FOREIGN KEY(repository,digest) REFERENCES ecr_images(repository,digest) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_lifecycle (repository INTEGER PRIMARY KEY REFERENCES ecr_repositories(id) ON DELETE CASCADE,document TEXT NOT NULL,evaluated REAL NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS ecr_authorizations (token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,expires REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS ecr_uploads (id TEXT PRIMARY KEY,repository INTEGER NOT NULL REFERENCES ecr_repositories(id) ON DELETE CASCADE,size INTEGER NOT NULL DEFAULT 0,created REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS ecr_upload_parts (upload TEXT NOT NULL REFERENCES ecr_uploads(id) ON DELETE CASCADE,offset INTEGER NOT NULL,data BLOB NOT NULL,PRIMARY KEY(upload,offset));
            CREATE TABLE IF NOT EXISTS ecr_blobs (repository INTEGER NOT NULL REFERENCES ecr_repositories(id) ON DELETE CASCADE,digest TEXT NOT NULL,size INTEGER NOT NULL,PRIMARY KEY(repository,digest));
            CREATE TABLE IF NOT EXISTS ecr_blob_chunks (repository INTEGER NOT NULL,digest TEXT NOT NULL,offset INTEGER NOT NULL,data BLOB NOT NULL,PRIMARY KEY(repository,digest,offset),FOREIGN KEY(repository,digest) REFERENCES ecr_blobs(repository,digest) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_backfills(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ecr_backfill_registry ON ecr_backfills(account,region,id);
            CREATE INDEX IF NOT EXISTS ecr_backfill_end ON ecr_backfills(json_extract(document,'$.endedAt'));
            CREATE TABLE IF NOT EXISTS ecr_backfill_images(seq INTEGER PRIMARY KEY,job TEXT NOT NULL REFERENCES ecr_backfills(id) ON DELETE CASCADE,source INTEGER NOT NULL,name TEXT NOT NULL,digest TEXT NOT NULL,tag TEXT,status TEXT,failure TEXT);
            CREATE INDEX IF NOT EXISTS ecr_backfill_pending ON ecr_backfill_images(job,status,seq);
            CREATE INDEX IF NOT EXISTS ecr_backfill_results ON ecr_backfill_images(job,seq);
            CREATE TABLE IF NOT EXISTS ecr_replication(account TEXT NOT NULL,region TEXT NOT NULL,configuration TEXT NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS ecr_replication_status(repository INTEGER NOT NULL,digest TEXT NOT NULL,region TEXT NOT NULL,failure TEXT,PRIMARY KEY(repository,digest,region),FOREIGN KEY(repository,digest) REFERENCES ecr_images(repository,digest) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_account_settings(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS ecr_pull_exclusions(account TEXT NOT NULL,region TEXT NOT NULL,principal TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(account,region,principal));
            CREATE TABLE IF NOT EXISTS ecr_image_pulls(repository INTEGER NOT NULL,digest TEXT NOT NULL,pulled REAL NOT NULL,PRIMARY KEY(repository,digest),FOREIGN KEY(repository,digest) REFERENCES ecr_images(repository,digest) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_images (repository INTEGER NOT NULL REFERENCES ecr_repositories(id) ON DELETE CASCADE,digest TEXT NOT NULL,media_type TEXT NOT NULL,manifest TEXT NOT NULL,size INTEGER NOT NULL,pushed REAL NOT NULL,PRIMARY KEY(repository,digest));
            CREATE INDEX IF NOT EXISTS ecr_manifest_lists ON ecr_images(repository) WHERE json_extract(manifest,'$.manifests') IS NOT NULL;
            CREATE INDEX IF NOT EXISTS ecr_subject ON ecr_images(repository,json_extract(manifest,'$.subject.digest'),digest) WHERE json_extract(manifest,'$.subject.digest') IS NOT NULL;
            CREATE TABLE IF NOT EXISTS ecr_pending_artifacts (
                repository INTEGER NOT NULL,digest TEXT NOT NULL,subject TEXT NOT NULL,due REAL NOT NULL,
                PRIMARY KEY(repository,digest),FOREIGN KEY(repository,digest) REFERENCES ecr_images(repository,digest) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS ecr_artifact_due ON ecr_pending_artifacts(due);
            CREATE TABLE IF NOT EXISTS ecr_image_tags (repository INTEGER NOT NULL,tag TEXT NOT NULL,digest TEXT NOT NULL,PRIMARY KEY(repository,tag),FOREIGN KEY(repository,digest) REFERENCES ecr_images(repository,digest) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_pull_cache (repository INTEGER NOT NULL,tag TEXT NOT NULL,checked REAL NOT NULL,PRIMARY KEY(repository,tag),FOREIGN KEY(repository,tag) REFERENCES ecr_image_tags(repository,tag) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS ecr_downloads (token TEXT PRIMARY KEY,repository INTEGER NOT NULL,digest TEXT NOT NULL,expires REAL NOT NULL,FOREIGN KEY(repository,digest) REFERENCES ecr_blobs(repository,digest) ON DELETE CASCADE);")?;
        #[cfg(feature = "applicationautoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_roles(arn TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,namespace TEXT NOT NULL,role_id TEXT);
            CREATE TABLE IF NOT EXISTS application_scaling_targets (account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,arn TEXT NOT NULL UNIQUE,document TEXT NOT NULL,tags TEXT NOT NULL,PRIMARY KEY(account,region,resource));
            CREATE TABLE IF NOT EXISTS application_scaling_activities (id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,document TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS application_scaling_schedules (account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,due REAL,PRIMARY KEY(account,region,resource,name),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS application_scaling_policies (account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL UNIQUE,document TEXT NOT NULL,movement TEXT NOT NULL DEFAULT '{}',PRIMARY KEY(account,region,resource,name),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS application_scaling_forecasts (policy TEXT PRIMARY KEY REFERENCES application_scaling_policies(arn) ON DELETE CASCADE, updated REAL NOT NULL, configuration TEXT NOT NULL, document TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS application_scaling_predictive_due ON application_scaling_policies(json_extract(document,'$.PolicyType'), coalesce(json_extract(movement,'$.PredictiveDue'),0));
            CREATE TABLE IF NOT EXISTS application_scaling_decisions (account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,resource),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);")?;
        #[cfg(feature = "applicationautoscaling")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('application_scaling_policies') WHERE name='remote_cloudwatch')", [], |r| r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE application_scaling_policies ADD COLUMN remote_cloudwatch INTEGER NOT NULL DEFAULT 0", [])?;
        }
        #[cfg(feature = "applicationautoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_alarm_receipts(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,batch TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS application_scaling_alarm_cleanup(account TEXT NOT NULL,region TEXT NOT NULL,policy TEXT NOT NULL,PRIMARY KEY(account,region,policy));")?;
        #[cfg(feature = "applicationautoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_alarm_updates (
            account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,name TEXT NOT NULL,
            policy TEXT NOT NULL,token TEXT NOT NULL,document TEXT NOT NULL,
            PRIMARY KEY(account,region,resource),UNIQUE(token),
            FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE
        );")?;
        #[cfg(feature = "applicationautoscaling")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('application_scaling_policies') WHERE name='cloudwatch_revision')", [], |r|r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE application_scaling_policies ADD COLUMN cloudwatch_revision TEXT NOT NULL DEFAULT ''", [])?;
        }
        #[cfg(feature = "applicationautoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_ecs (
            account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,owner TEXT NOT NULL,lifetime TEXT NOT NULL,document TEXT NOT NULL,observed REAL NOT NULL,
            PRIMARY KEY(account,region,resource),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS application_scaling_capacity (
            account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,activity TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,available REAL NOT NULL DEFAULT 0,last_error TEXT,
            PRIMARY KEY(account,region,resource),UNIQUE(id),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS application_scaling_capacity_cleanup(account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(account,region,owner));")?;
        #[cfg(feature = "applicationautoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_kafka (
            account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,owner TEXT NOT NULL,lifetime TEXT NOT NULL,document TEXT NOT NULL,observed REAL NOT NULL,
            PRIMARY KEY(account,region,resource),FOREIGN KEY(account,region,resource) REFERENCES application_scaling_targets(account,region,resource) ON DELETE CASCADE);")?;
        #[cfg(feature = "msk")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS msk_scaling_receipts(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,result TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS msk_scaling_releases(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(account,region,owner));")?;
        #[cfg(feature = "ecs")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_scaling_receipts(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,result TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS ecs_scaling_releases(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(account,region,owner));")?;
        #[cfg(all(feature = "applicationautoscaling", feature = "cloudwatch"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS application_scaling_alarms(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,policy TEXT NOT NULL,direction TEXT NOT NULL,PRIMARY KEY(account,region,name),UNIQUE(policy,direction),FOREIGN KEY(policy) REFERENCES application_scaling_policies(arn) ON DELETE CASCADE,FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE);")?;
        #[cfg(feature = "msk")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS msk_metric_checkpoints(cluster TEXT PRIMARY KEY REFERENCES msk_clusters(arn) ON DELETE CASCADE,slot INTEGER NOT NULL);")?;
        #[cfg(feature = "msk")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('msk_metric_checkpoints') WHERE name='sample')", [], |r| r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE msk_metric_checkpoints ADD COLUMN sample TEXT NOT NULL DEFAULT '{}'", [])?;
        }
        #[cfg(feature = "msk")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('msk_metric_checkpoints') WHERE name='owner')", [], |r| r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE msk_metric_checkpoints ADD COLUMN owner TEXT", [])?;
        }
        #[cfg(feature = "msk")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS msk_metric_pending (
            id TEXT PRIMARY KEY, cluster TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
            account TEXT NOT NULL, region TEXT NOT NULL, slot INTEGER NOT NULL, document TEXT NOT NULL,
            available INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0
        );")?;
        #[cfg(feature = "ecs")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_metric_checkpoints(account TEXT NOT NULL,region TEXT NOT NULL,service TEXT NOT NULL,slot INTEGER NOT NULL,PRIMARY KEY(account,region,service));")?;
        #[cfg(feature = "ecs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_metric_checkpoints') WHERE name='owner')", [], |r| r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE ecs_metric_checkpoints ADD COLUMN owner TEXT", [])?;
        }
        #[cfg(feature = "ecs")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_metric_pending (
            id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, service TEXT NOT NULL,
            slot INTEGER NOT NULL, document TEXT NOT NULL, available INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY(account,region,service) REFERENCES ecs_metric_checkpoints(account,region,service) ON DELETE CASCADE
        );")?;
        #[cfg(feature = "ecs")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_clusters (account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,arn));
            CREATE TABLE IF NOT EXISTS ecs_gateways (
                account TEXT NOT NULL, region TEXT NOT NULL, arn TEXT PRIMARY KEY, name TEXT NOT NULL,
                document TEXT NOT NULL, token TEXT, fingerprint TEXT, UNIQUE(account,region,name)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS ecs_gateway_tokens ON ecs_gateways(account,region,token) WHERE token IS NOT NULL;
            CREATE TABLE IF NOT EXISTS ecs_gateway_clusters (
                gateway TEXT NOT NULL REFERENCES ecs_gateways(arn) ON DELETE CASCADE,
                cluster TEXT NOT NULL, status TEXT NOT NULL DEFAULT 'ACTIVE', PRIMARY KEY(gateway,cluster)
            );
            CREATE INDEX IF NOT EXISTS ecs_gateway_cluster ON ecs_gateway_clusters(cluster,status);
            CREATE TABLE IF NOT EXISTS ecs_container_instances (account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,arn),FOREIGN KEY(account,region,cluster) REFERENCES ecs_clusters(account,region,arn));
            CREATE TABLE IF NOT EXISTS ecs_agent_updates(
                account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,due REAL NOT NULL,
                PRIMARY KEY(account,region,arn),
                FOREIGN KEY(account,region,arn) REFERENCES ecs_container_instances(account,region,arn) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS ecs_container_instance_cluster ON ecs_container_instances(account,region,cluster);
            CREATE TABLE IF NOT EXISTS ecs_capacity_providers (account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,arn));
            CREATE TABLE IF NOT EXISTS ecs_account_settings (account TEXT NOT NULL,region TEXT NOT NULL,principal TEXT NOT NULL,name TEXT NOT NULL,value TEXT NOT NULL,PRIMARY KEY(account,region,principal,name));
            CREATE TABLE IF NOT EXISTS ecs_daemons (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, arn TEXT PRIMARY KEY,
                cluster TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL, internal TEXT NOT NULL,
                UNIQUE(partition,account,region,cluster,name)
            );
            CREATE TABLE IF NOT EXISTS ecs_daemon_revisions (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, arn TEXT PRIMARY KEY,
                daemon TEXT NOT NULL, document TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ecs_revisions_by_daemon ON ecs_daemon_revisions(daemon);
            CREATE TABLE IF NOT EXISTS ecs_daemon_deployments (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, arn TEXT PRIMARY KEY,
                daemon TEXT NOT NULL, document TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ecs_deployments_by_daemon ON ecs_daemon_deployments(daemon);
            CREATE TABLE IF NOT EXISTS ecs_daemon_task_definitions (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, family TEXT NOT NULL, revision INTEGER NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(partition,account,region,family,revision)
            );
            CREATE TABLE IF NOT EXISTS ecs_task_definitions (account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,family TEXT NOT NULL,revision INTEGER NOT NULL,document TEXT NOT NULL,deleted INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(account,region,arn),UNIQUE(account,region,family,revision));
            CREATE TABLE IF NOT EXISTS ecs_services (account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,region,cluster,arn));
            CREATE INDEX IF NOT EXISTS ecs_service_arn ON ecs_services(account,region,arn);
            CREATE TABLE IF NOT EXISTS ecs_service_connect (
                service TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                namespace TEXT NOT NULL, configuration TEXT NOT NULL, resources TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS ecs_service_connect_namespace ON ecs_service_connect(account,region,namespace,service);
            CREATE TABLE IF NOT EXISTS ecs_deployment_events(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,available REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS ecs_service_deployments (account TEXT NOT NULL,region TEXT NOT NULL,service TEXT NOT NULL,arn TEXT PRIMARY KEY,document TEXT NOT NULL,revision TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS ecs_tasks (account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,arn TEXT PRIMARY KEY,document TEXT NOT NULL,internal TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS ecs_native_sources(address TEXT PRIMARY KEY,task TEXT NOT NULL UNIQUE REFERENCES ecs_tasks(arn) ON DELETE CASCADE,account TEXT NOT NULL,region TEXT NOT NULL,interface TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ecs_daemon_live_tasks ON ecs_tasks(json_extract(internal,'$.daemonArn'),arn)
                WHERE json_extract(internal,'$.daemonArn') IS NOT NULL AND json_extract(document,'$.lastStatus')!='STOPPED';
            CREATE INDEX IF NOT EXISTS ecs_task_scope ON ecs_tasks(account,region,cluster);
            CREATE INDEX IF NOT EXISTS ecs_task_container_instance ON ecs_tasks(account,region,cluster,json_extract(document,'$.containerInstanceArn')) WHERE json_extract(document,'$.containerInstanceArn') IS NOT NULL;
            CREATE TABLE IF NOT EXISTS ecs_requests (account TEXT NOT NULL,region TEXT NOT NULL,cluster TEXT NOT NULL,token TEXT NOT NULL,fingerprint TEXT NOT NULL,tasks TEXT NOT NULL,expires REAL NOT NULL,PRIMARY KEY(account,region,cluster,token));")?;
        #[cfg(feature = "ecs")]
        {
            connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_cluster_roles(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,role_id TEXT);")?;
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_clusters') WHERE name='role_token')", [], |r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE ecs_clusters ADD COLUMN role_token TEXT", [])?;
            }
        }
        #[cfg(feature = "ecs")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_task_definitions') WHERE name='efs_source')", [], |r| r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE ecs_task_definitions ADD COLUMN efs_source TEXT NOT NULL DEFAULT 'local'", [])?;
            }
            connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_efs_volumes(name TEXT PRIMARY KEY,token TEXT NOT NULL);")?;
        }
        #[cfg(feature = "ecs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_task_definitions') WHERE name='image_source')", [], |r| r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE ecs_task_definitions ADD COLUMN image_source TEXT NOT NULL DEFAULT 'local'", [])?;
        }
        #[cfg(feature = "ecs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_task_definitions') WHERE name='secret_sources')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE ecs_task_definitions ADD COLUMN secret_sources TEXT NOT NULL DEFAULT '{}'", [])?;
        }
        #[cfg(feature = "ecs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_task_definitions') WHERE name='credential_source')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE ecs_task_definitions ADD COLUMN credential_source TEXT NOT NULL DEFAULT 'local'", [])?;
        }
        #[cfg(feature = "ecs")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('ecs_task_definitions') WHERE name='network_source')", [], |r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE ecs_task_definitions ADD COLUMN network_source TEXT NOT NULL DEFAULT 'local'", [])?;
            }
            connection.execute_batch("CREATE TABLE IF NOT EXISTS ecs_network_requests(task TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,released INTEGER NOT NULL DEFAULT 0);CREATE TABLE IF NOT EXISTS ecs_balancer_requests(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL);")?;
        }

        #[cfg(feature = "firehose")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS firehose_streams(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,retry_at REAL NOT NULL DEFAULT 0,last_error TEXT,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS firehose_records(id INTEGER PRIMARY KEY AUTOINCREMENT,stream INTEGER NOT NULL REFERENCES firehose_streams(id) ON DELETE CASCADE,data BLOB NOT NULL,arrived REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS firehose_record_stream ON firehose_records(stream,id);
            CREATE TABLE IF NOT EXISTS firehose_s3_deliveries(stream INTEGER PRIMARY KEY REFERENCES firehose_streams(id) ON DELETE CASCADE,last_record INTEGER NOT NULL,record_count INTEGER NOT NULL,destination TEXT NOT NULL,object_key TEXT NOT NULL,data BLOB NOT NULL,encoding TEXT);
            CREATE TABLE IF NOT EXISTS firehose_kinesis_sources(delivery INTEGER PRIMARY KEY REFERENCES firehose_streams(id) ON DELETE CASCADE,source INTEGER NOT NULL,after_seq INTEGER NOT NULL,next_poll REAL NOT NULL DEFAULT 0,last_error TEXT);
            CREATE TABLE IF NOT EXISTS firehose_msk_sources(delivery INTEGER PRIMARY KEY REFERENCES firehose_streams(id) ON DELETE CASCADE,cluster_arn TEXT NOT NULL,topic TEXT NOT NULL,topic_id TEXT,started REAL,next_poll REAL NOT NULL DEFAULT 0,last_error TEXT);
            CREATE TABLE IF NOT EXISTS firehose_msk_partitions(delivery INTEGER NOT NULL REFERENCES firehose_msk_sources(delivery) ON DELETE CASCADE,partition INTEGER NOT NULL,checkpoint INTEGER,next_poll REAL NOT NULL DEFAULT 0,PRIMARY KEY(delivery,partition));")?;
        #[cfg(feature = "firehose")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('firehose_kinesis_sources') WHERE name='remote_source')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE firehose_kinesis_sources ADD COLUMN remote_source TEXT;")?;
        }
        #[cfg(feature = "firehose")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('firehose_msk_sources') WHERE name='remote_source')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE firehose_msk_sources ADD COLUMN remote_source TEXT;")?;
        }
        #[cfg(feature = "kinesis")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS kinesis_streams (id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS kinesis_account_settings(account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS kinesis_source_identities(stream INTEGER PRIMARY KEY REFERENCES kinesis_streams(id) ON DELETE CASCADE,identity TEXT NOT NULL UNIQUE);
            CREATE TABLE IF NOT EXISTS kinesis_shards (stream INTEGER NOT NULL REFERENCES kinesis_streams(id) ON DELETE CASCADE,shard TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(stream,shard));
            CREATE TABLE IF NOT EXISTS kinesis_records (seq INTEGER PRIMARY KEY AUTOINCREMENT,stream INTEGER NOT NULL,shard TEXT NOT NULL,partition_key TEXT NOT NULL,data BLOB NOT NULL,arrival REAL NOT NULL,FOREIGN KEY(stream,shard) REFERENCES kinesis_shards(stream,shard) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS kinesis_records_stream_shard ON kinesis_records(stream,shard,seq);
            CREATE INDEX IF NOT EXISTS kinesis_records_stream_seq ON kinesis_records(stream,seq);
            CREATE INDEX IF NOT EXISTS kinesis_records_retention ON kinesis_records(stream,arrival);
            CREATE TABLE IF NOT EXISTS kinesis_channels(
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                stream INTEGER NOT NULL REFERENCES kinesis_streams(id) ON DELETE CASCADE,
                document TEXT NOT NULL, tags TEXT NOT NULL, cursor INTEGER NOT NULL,
                ready REAL NOT NULL, next_delivery REAL NOT NULL, UNIQUE(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS kinesis_channels_due ON kinesis_channels(next_delivery);
            CREATE INDEX IF NOT EXISTS kinesis_channels_stream ON kinesis_channels(stream);
            CREATE TABLE IF NOT EXISTS kinesis_queues(
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                stream INTEGER NOT NULL REFERENCES kinesis_streams(id) ON DELETE CASCADE,
                document TEXT NOT NULL, tags TEXT NOT NULL, start_seq INTEGER NOT NULL,
                start_time REAL NOT NULL, ready REAL NOT NULL, UNIQUE(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS kinesis_queues_stream ON kinesis_queues(stream);
            CREATE TABLE IF NOT EXISTS kinesis_queue_records(
                queue TEXT NOT NULL REFERENCES kinesis_queues(arn) ON DELETE CASCADE,
                seq INTEGER NOT NULL REFERENCES kinesis_records(seq) ON DELETE CASCADE,
                receipt TEXT, visible REAL NOT NULL DEFAULT 0, received INTEGER NOT NULL DEFAULT 0,
                first_received REAL, dead INTEGER NOT NULL DEFAULT 0, acknowledged INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(queue,seq)
            );
            CREATE INDEX IF NOT EXISTS kinesis_queue_receipts ON kinesis_queue_records(queue,receipt) WHERE receipt IS NOT NULL;
            CREATE INDEX IF NOT EXISTS kinesis_queue_records_seq ON kinesis_queue_records(seq);
            CREATE INDEX IF NOT EXISTS kinesis_queue_visible ON kinesis_queue_records(queue,acknowledged,dead,visible,seq);
            CREATE TABLE IF NOT EXISTS kinesis_tokens (token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,document TEXT NOT NULL,expires REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS kinesis_tokens_expiry ON kinesis_tokens(expires);
            CREATE TABLE IF NOT EXISTS kinesis_consumers(id INTEGER PRIMARY KEY AUTOINCREMENT,stream INTEGER NOT NULL REFERENCES kinesis_streams(id) ON DELETE CASCADE,name TEXT NOT NULL,arn TEXT NOT NULL UNIQUE,document TEXT NOT NULL,tags TEXT NOT NULL,UNIQUE(stream,name));
            CREATE TABLE IF NOT EXISTS kinesis_subscriptions(consumer TEXT NOT NULL REFERENCES kinesis_consumers(arn) ON DELETE CASCADE,stream INTEGER NOT NULL,shard TEXT NOT NULL,token TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(consumer,shard),FOREIGN KEY(stream,shard) REFERENCES kinesis_shards(stream,shard) ON DELETE CASCADE);
            DELETE FROM kinesis_subscriptions;")?;
        #[cfg(feature = "kinesis")]
        if !connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('kinesis_shards') WHERE name='created')",
            [],
            |r| r.get::<_, bool>(0),
        )? {
            connection.execute_batch("BEGIN;
                ALTER TABLE kinesis_shards ADD COLUMN created REAL NOT NULL DEFAULT 0;
                ALTER TABLE kinesis_shards ADD COLUMN closed REAL;
                UPDATE kinesis_shards SET created=(SELECT json_extract(document,'$.StreamCreationTimestamp') FROM kinesis_streams WHERE id=stream);
                COMMIT;")?;
        }
        #[cfg(feature="kinesis")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('kinesis_records') WHERE name='kms_key')",[],|r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE kinesis_records ADD COLUMN kms_key TEXT;")?;
        }
        #[cfg(feature = "kinesis")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('kinesis_streams') WHERE name='warm_ready')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE kinesis_streams ADD COLUMN warm_ready REAL", [])?;
        }
        #[cfg(feature = "kinesis")]
        connection.execute("CREATE INDEX IF NOT EXISTS kinesis_warm_updates ON kinesis_streams(account,region,warm_ready) WHERE warm_ready IS NOT NULL", [])?;
        #[cfg(feature = "kinesis")]
        for table in ["kinesis_streams", "kinesis_records"] {
            if !connection.query_row(&format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name='kms_remote')"), [], |r|r.get::<_,bool>(0))? {
                connection.execute(&format!("ALTER TABLE {table} ADD COLUMN kms_remote INTEGER NOT NULL DEFAULT 0"), [])?;
            }
        }
        #[cfg(feature = "cloudfrontkeyvaluestore")]
        crate::cloudfrontkeyvaluestore::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::keyvaluestore::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::functions::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS cloudfront_distributions(partition TEXT NOT NULL,account TEXT NOT NULL,id TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,etag TEXT NOT NULL,tags TEXT NOT NULL,PRIMARY KEY(partition,account,id),UNIQUE(partition,account,reference));
            CREATE TABLE IF NOT EXISTS cloudfront_tenants(
                partition TEXT NOT NULL, account TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, etag TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(partition,account,id), UNIQUE(partition,account,name)
            );
            CREATE INDEX IF NOT EXISTS cloudfront_tenant_distribution ON cloudfront_tenants(partition,account,json_extract(document,'$.DistributionId'));
            CREATE INDEX IF NOT EXISTS cloudfront_tenant_group ON cloudfront_tenants(partition,account,json_extract(document,'$.ConnectionGroupId'));
            CREATE TABLE IF NOT EXISTS cloudfront_tenant_domains(
                partition TEXT NOT NULL, account TEXT NOT NULL, tenant TEXT NOT NULL, domain TEXT NOT NULL,
                PRIMARY KEY(partition,domain),
                FOREIGN KEY(partition,account,tenant) REFERENCES cloudfront_tenants(partition,account,id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS cloudfront_domain_lookup ON cloudfront_tenant_domains(domain);
            CREATE INDEX IF NOT EXISTS cloudfront_domain_tenant ON cloudfront_tenant_domains(partition,account,tenant);
            CREATE TABLE IF NOT EXISTS cloudfront_vpc_origins(
                partition TEXT NOT NULL, account TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, etag TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(partition,account,id), UNIQUE(partition,account,name)
            );
            CREATE TABLE IF NOT EXISTS cloudfront_connection_groups(
                partition TEXT NOT NULL, account TEXT NOT NULL, id TEXT NOT NULL, name TEXT NOT NULL,
                endpoint TEXT NOT NULL, document TEXT NOT NULL, etag TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(partition,account,id), UNIQUE(partition,account,name), UNIQUE(endpoint)
            );
            CREATE INDEX IF NOT EXISTS cloudfront_group_anycast ON cloudfront_connection_groups(partition,account,json_extract(document,'$.AnycastIpListId'));
            CREATE TABLE IF NOT EXISTS cloudfront_anycast(slot INTEGER PRIMARY KEY,partition TEXT NOT NULL,account TEXT NOT NULL,id TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,etag TEXT NOT NULL,tags TEXT NOT NULL,UNIQUE(partition,account,id),UNIQUE(partition,account,name));
            CREATE TABLE IF NOT EXISTS cloudfront_policies(partition TEXT NOT NULL,account TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,etag TEXT NOT NULL,PRIMARY KEY(partition,account,kind,id),UNIQUE(partition,account,kind,name));
            CREATE TABLE IF NOT EXISTS cloudfront_continuous_deployment_policies(partition TEXT NOT NULL,account TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,etag TEXT NOT NULL,PRIMARY KEY(partition,account,id));
            CREATE TABLE IF NOT EXISTS cloudfront_monitoring_subscriptions(
                partition TEXT NOT NULL, account TEXT NOT NULL, distribution TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(partition,account,distribution),
                FOREIGN KEY(partition,account,distribution) REFERENCES cloudfront_distributions(partition,account,id) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS cloudfront_deployment_sessions(
                partition TEXT NOT NULL, account TEXT NOT NULL, policy TEXT NOT NULL, token TEXT NOT NULL,
                created INTEGER NOT NULL, last_seen INTEGER NOT NULL, staging INTEGER NOT NULL,
                PRIMARY KEY(partition,account,policy,token),
                FOREIGN KEY(partition,account,policy) REFERENCES cloudfront_continuous_deployment_policies(partition,account,id) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS cloudfront_deployment_expiry ON cloudfront_deployment_sessions(partition,account,policy,last_seen);
            CREATE TABLE IF NOT EXISTS cloudfront_viewer(id INTEGER PRIMARY KEY CHECK(id=1),port INTEGER NOT NULL,material TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS cloudfront_invalidations(partition TEXT NOT NULL,account TEXT NOT NULL,distribution TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(partition,account,distribution,id));")?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::origins::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::certificates::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::standard_logs::migrate(&connection)?;
        #[cfg(feature = "cloudfront")]
        crate::cloudfront::realtime_logs::migrate(&connection)?;
        #[cfg(feature = "route53")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS route53_cidr_collections(account TEXT NOT NULL,id TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,blocks TEXT NOT NULL,PRIMARY KEY(account,id),UNIQUE(account,reference));
            CREATE TABLE IF NOT EXISTS route53_cidr_pages(token TEXT PRIMARY KEY,account TEXT NOT NULL,scope TEXT NOT NULL,position INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS route53_zones (id TEXT PRIMARY KEY,account TEXT NOT NULL,name TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,UNIQUE(account,reference));
            CREATE TABLE IF NOT EXISTS route53_vpc_authorizations(
                zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,
                region TEXT NOT NULL,vpc TEXT NOT NULL,PRIMARY KEY(zone,region,vpc));
            CREATE VIEW IF NOT EXISTS route53_vpc_zones AS
                SELECT z.id AS zone,z.name,z.account AS owner,
                    coalesce(json_extract(v.value,'$.Owner'),z.account) AS account,
                    json_extract(v.value,'$.VPCRegion') AS region,json_extract(v.value,'$.VPCId') AS vpc
                FROM route53_zones z,json_each(z.internal,'$.VPCs') v;
            CREATE TABLE IF NOT EXISTS route53_query_logs(zone TEXT PRIMARY KEY REFERENCES route53_zones(id) ON DELETE CASCADE,account TEXT NOT NULL,id TEXT NOT NULL,arn TEXT NOT NULL,UNIQUE(account,id));
            CREATE TABLE IF NOT EXISTS route53_delegation_sets(account TEXT NOT NULL,id TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,id),UNIQUE(account,reference));
            CREATE INDEX IF NOT EXISTS route53_zone_delegation ON route53_zones(account,json_extract(internal,'$.DelegationSet.Id')) WHERE json_extract(internal,'$.DelegationSet.Id') IS NOT NULL;
            CREATE TABLE IF NOT EXISTS route53_health_checks(account TEXT NOT NULL,id TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,id),UNIQUE(account,reference));
            CREATE TABLE IF NOT EXISTS route53_health_sources(account TEXT NOT NULL,id TEXT NOT NULL,reference TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,PRIMARY KEY(account,id),UNIQUE(account,reference));
            CREATE TABLE IF NOT EXISTS route53_protections (
                zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,
                name TEXT NOT NULL, kind TEXT NOT NULL, sort_name TEXT NOT NULL, comment TEXT,
                PRIMARY KEY(zone,name,kind));
            CREATE INDEX IF NOT EXISTS route53_protection_order ON route53_protections(zone,sort_name,kind);
            CREATE TABLE IF NOT EXISTS route53_records (zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,name TEXT NOT NULL,kind TEXT NOT NULL,identifier TEXT NOT NULL DEFAULT '',document TEXT NOT NULL,PRIMARY KEY(zone,name,kind,identifier));
            CREATE TABLE IF NOT EXISTS route53_traffic_policies(
                account TEXT NOT NULL,id TEXT NOT NULL,name TEXT NOT NULL,sequence INTEGER NOT NULL,
                PRIMARY KEY(account,id),UNIQUE(account,name));
            CREATE TABLE IF NOT EXISTS route53_traffic_versions(
                account TEXT NOT NULL,policy TEXT NOT NULL,version INTEGER NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,policy,version),
                FOREIGN KEY(account,policy) REFERENCES route53_traffic_policies(account,id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS route53_traffic_instances(
                account TEXT NOT NULL,id TEXT NOT NULL,zone TEXT NOT NULL REFERENCES route53_zones(id),
                policy TEXT NOT NULL,version INTEGER NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,id),
                FOREIGN KEY(account,policy,version) REFERENCES route53_traffic_versions(account,policy,version));
            CREATE INDEX IF NOT EXISTS route53_traffic_zone ON route53_traffic_instances(zone);
            CREATE INDEX IF NOT EXISTS route53_traffic_version ON route53_traffic_instances(account,policy,version);
            CREATE INDEX IF NOT EXISTS route53_zone_name ON route53_zones(name);
            CREATE TABLE IF NOT EXISTS route53_activity (
                zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,name TEXT NOT NULL,
                kind TEXT NOT NULL,identifier TEXT NOT NULL DEFAULT '',expires INTEGER NOT NULL,
                PRIMARY KEY(zone,name,kind,identifier));
            CREATE INDEX IF NOT EXISTS route53_activity_expiry ON route53_activity(zone,expires);
            CREATE TABLE IF NOT EXISTS route53_history (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,
                change_id TEXT NOT NULL,submitted INTEGER NOT NULL,summary TEXT NOT NULL,batch TEXT NOT NULL,
                UNIQUE(zone,change_id));
            CREATE INDEX IF NOT EXISTS route53_history_order ON route53_history(zone,seq);
            CREATE INDEX IF NOT EXISTS route53_history_time ON route53_history(zone,submitted);
            CREATE TABLE IF NOT EXISTS route53_changes (id TEXT PRIMARY KEY,account TEXT NOT NULL,document TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS route53_cloudmap_requests(namespace TEXT PRIMARY KEY,revision INTEGER NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,zone TEXT);
            CREATE TABLE IF NOT EXISTS route53_service_records(service TEXT NOT NULL,zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,name TEXT NOT NULL,kind TEXT NOT NULL,policy TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(zone,name,kind));")?;
        #[cfg(feature = "route53")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('route53_records') WHERE name='identifier')", [], |r| r.get::<_, bool>(0))? {
            connection.execute_batch("BEGIN IMMEDIATE;
                ALTER TABLE route53_records RENAME TO route53_records_legacy;
                CREATE TABLE route53_records (zone TEXT NOT NULL REFERENCES route53_zones(id) ON DELETE CASCADE,name TEXT NOT NULL,kind TEXT NOT NULL,identifier TEXT NOT NULL DEFAULT '',document TEXT NOT NULL,PRIMARY KEY(zone,name,kind,identifier));
                INSERT INTO route53_records(zone,name,kind,document) SELECT zone,name,kind,document FROM route53_records_legacy;
                DROP TABLE route53_records_legacy;
                COMMIT;")?;
        }
        #[cfg(feature = "route53")]
        crate::route53::cloudmap::migrate(&connection)?;
        #[cfg(all(feature = "route53", feature = "discovery", not(feature = "elbv2")))]
        connection.execute_batch("CREATE TEMP TABLE route53_elb_aliases(
            account TEXT NOT NULL,name TEXT NOT NULL,zone TEXT NOT NULL,address TEXT NOT NULL,
            ip_address_type TEXT NOT NULL,healthy INTEGER NOT NULL,expires INTEGER NOT NULL,PRIMARY KEY(account,name)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS route53_external_aliases ON route53_records(zone)
                WHERE json_type(document,'$.AliasTarget')='object';
            CREATE INDEX IF NOT EXISTS route53_service_aliases ON route53_service_records(zone)
                WHERE instr(document,'AliasTarget')>0;")?;
        #[cfg(feature = "servicediscovery")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS discovery_namespaces(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,zone TEXT UNIQUE,UNIQUE(account,region,name));
            CREATE TABLE IF NOT EXISTS discovery_services(id TEXT PRIMARY KEY,namespace TEXT NOT NULL REFERENCES discovery_namespaces(id),name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,attributes TEXT NOT NULL DEFAULT '{}',revision INTEGER NOT NULL DEFAULT 1,UNIQUE(namespace,name));
            CREATE TABLE IF NOT EXISTS discovery_instances(service TEXT NOT NULL REFERENCES discovery_services(id) ON DELETE CASCADE,id TEXT NOT NULL,document TEXT NOT NULL,health TEXT NOT NULL,PRIMARY KEY(service,id));
            CREATE TABLE IF NOT EXISTS discovery_ecs_instances(service TEXT NOT NULL,id TEXT NOT NULL,task TEXT NOT NULL,PRIMARY KEY(service,id),FOREIGN KEY(service,id) REFERENCES discovery_instances(service,id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS discovery_ecs_tasks(account TEXT NOT NULL,region TEXT NOT NULL,task TEXT NOT NULL,request TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,task));
            CREATE TABLE IF NOT EXISTS discovery_operations(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS discovery_requests(account TEXT NOT NULL,region TEXT NOT NULL,action TEXT NOT NULL,token TEXT NOT NULL,input TEXT NOT NULL,output TEXT NOT NULL,PRIMARY KEY(account,region,action,token));")?;
        #[cfg(feature = "servicediscovery")]
        crate::servicediscovery::remote::migrate(&connection)?;
        #[cfg(all(feature = "xray", feature = "logs"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS xray_span_events(
            event INTEGER PRIMARY KEY REFERENCES logs_events(id) ON DELETE CASCADE,
            account TEXT NOT NULL,region TEXT NOT NULL,trace TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS xray_span_lookup ON xray_span_events(account,region,trace,event);")?;
        #[cfg(feature = "xray")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS xray_destinations(account TEXT NOT NULL,region TEXT NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS xray_retrievals(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,created REAL NOT NULL,status TEXT NOT NULL,request TEXT NOT NULL,cutoff INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS xray_indexing_rules(account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS xray_traces(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,start REAL NOT NULL,end REAL NOT NULL,PRIMARY KEY(account,region,id));
            CREATE INDEX IF NOT EXISTS xray_trace_window ON xray_traces(account,region,start DESC,id);
            CREATE INDEX IF NOT EXISTS xray_trace_expiry ON xray_traces(account,region,end);
            CREATE TABLE IF NOT EXISTS xray_groups(
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL,
                document TEXT NOT NULL,tags TEXT NOT NULL,version INTEGER NOT NULL DEFAULT 1,
                PRIMARY KEY(account,region,name),UNIQUE(account,region,arn)
            );
            CREATE TABLE IF NOT EXISTS xray_insights(
                account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region,id)
            );
            CREATE INDEX IF NOT EXISTS xray_insight_service ON xray_insights(
                account,region,json_extract(document,'$.GroupARN'),json_extract(document,'$.RootCauseServiceId.Name'),
                json_extract(document,'$.LastUpdateTime') DESC);
            CREATE INDEX IF NOT EXISTS xray_insight_expiry ON xray_insights(account,region,json_extract(document,'$.LastUpdateTime'));
            CREATE TABLE IF NOT EXISTS xray_notifications(
                id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,
                insight TEXT NOT NULL,document TEXT NOT NULL,available REAL NOT NULL DEFAULT 0,
                attempts INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS xray_notification_order ON xray_notifications(insight,id);
            CREATE TABLE IF NOT EXISTS xray_insight_events(
                account TEXT NOT NULL,region TEXT NOT NULL,insight TEXT NOT NULL,trace TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region,insight,trace),
                FOREIGN KEY(account,region,insight) REFERENCES xray_insights(account,region,id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS xray_insight_trace ON xray_insight_events(account,region,trace,insight);
            CREATE TABLE IF NOT EXISTS xray_group_traces(
                account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,trace TEXT NOT NULL,version INTEGER NOT NULL,
                PRIMARY KEY(account,region,group_name,trace),
                FOREIGN KEY(account,region,group_name) REFERENCES xray_groups(account,region,name) ON DELETE CASCADE,
                FOREIGN KEY(account,region,trace) REFERENCES xray_traces(account,region,id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS xray_group_trace_lookup ON xray_group_traces(account,region,trace);
            CREATE TABLE IF NOT EXISTS xray_segments(account TEXT NOT NULL,region TEXT NOT NULL,trace TEXT NOT NULL,id TEXT NOT NULL,start REAL NOT NULL,end REAL NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,trace,id),FOREIGN KEY(account,region,trace) REFERENCES xray_traces(account,region,id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS xray_sampling_state(account TEXT NOT NULL,region TEXT NOT NULL,modified REAL NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS xray_sampling_rules(account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,tags TEXT NOT NULL,PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS xray_sampling_statistics(
                account TEXT NOT NULL,region TEXT NOT NULL,rule TEXT NOT NULL,client TEXT NOT NULL,
                timestamp REAL NOT NULL,requests INTEGER NOT NULL,sampled INTEGER NOT NULL,borrowed INTEGER NOT NULL,
                PRIMARY KEY(account,region,rule,client,timestamp),
                FOREIGN KEY(account,region,rule) REFERENCES xray_sampling_rules(account,region,name) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS xray_sampling_window ON xray_sampling_statistics(account,region,timestamp);")?;
        #[cfg(feature = "ses")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ses_resources(account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,created REAL NOT NULL,PRIMARY KEY(account,region,kind,name));
            CREATE INDEX IF NOT EXISTS ses_resource_address ON ses_resources(account,region,kind,lower(name));
            CREATE INDEX IF NOT EXISTS ses_endpoint_id ON ses_resources(account,json_extract(document,'$.EndpointId')) WHERE kind='multi-region-endpoint';
            CREATE INDEX IF NOT EXISTS ses_pending_exports ON ses_resources(created) WHERE kind='export-job' AND json_extract(document,'$.JobStatus') IN ('CREATED','PROCESSING');
            CREATE TABLE IF NOT EXISTS ses_export_files(job TEXT PRIMARY KEY,format TEXT NOT NULL,body BLOB NOT NULL);
            CREATE TABLE IF NOT EXISTS ses_export_links(id TEXT PRIMARY KEY,job TEXT NOT NULL,expires REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS ses_export_expiry ON ses_export_links(expires);
            CREATE TABLE IF NOT EXISTS ses_messages(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ses_message_scope ON ses_messages(account,region);
            CREATE TABLE IF NOT EXISTS ses_cognito_receipts(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,digest TEXT NOT NULL,response TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS ses_send_stats(account TEXT NOT NULL,region TEXT NOT NULL,period INTEGER NOT NULL,recipients INTEGER NOT NULL,PRIMARY KEY(account,region,period));")?;
        #[cfg(feature = "acm")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS acm_certificates (account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,material TEXT NOT NULL,tags TEXT NOT NULL,PRIMARY KEY(account,region,arn));
            CREATE TABLE IF NOT EXISTS acm_expiry_settings(
                account TEXT NOT NULL,region TEXT NOT NULL,days INTEGER NOT NULL,PRIMARY KEY(account,region));
            CREATE TABLE IF NOT EXISTS acm_expiry_requests(
                account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,days INTEGER,expires INTEGER NOT NULL,
                PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS acm_expiry_schedule(
                account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,due INTEGER NOT NULL DEFAULT 0,
                last_day INTEGER,PRIMARY KEY(account,region,arn),
                FOREIGN KEY(account,region,arn) REFERENCES acm_certificates(account,region,arn) ON DELETE CASCADE);
            CREATE INDEX IF NOT EXISTS acm_expiry_due ON acm_expiry_schedule(due);
            INSERT OR IGNORE INTO acm_expiry_schedule(account,region,arn) SELECT account,region,arn FROM acm_certificates;
            CREATE TRIGGER IF NOT EXISTS acm_schedule_new AFTER INSERT ON acm_certificates BEGIN
                INSERT INTO acm_expiry_schedule(account,region,arn) VALUES(NEW.account,NEW.region,NEW.arn);
            END;
            CREATE TRIGGER IF NOT EXISTS acm_schedule_reimport AFTER UPDATE OF material ON acm_certificates BEGIN
                UPDATE acm_expiry_schedule SET due=0,last_day=NULL WHERE account=NEW.account AND region=NEW.region AND arn=NEW.arn;
            END;
            CREATE TABLE IF NOT EXISTS acm_elbv2_references(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS acm_authority (id INTEGER PRIMARY KEY CHECK(id=1),material TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS acm_requests (account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,fingerprint TEXT NOT NULL,arn TEXT NOT NULL,expires INTEGER NOT NULL,PRIMARY KEY(account,region,token,fingerprint),FOREIGN KEY(account,region,arn) REFERENCES acm_certificates(account,region,arn) ON DELETE CASCADE);")?;
        #[cfg(feature = "elbv2")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elbv2_autoscaling_references(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
        CREATE TABLE IF NOT EXISTS elbv2_ecs_references(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
        CREATE TABLE IF NOT EXISTS elbv2_ecs_traffic(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,token TEXT NOT NULL,sequence INTEGER NOT NULL,request TEXT NOT NULL,active INTEGER NOT NULL,PRIMARY KEY(account,region,owner,token));
        CREATE TABLE IF NOT EXISTS elbv2_ecs_tasks(account TEXT NOT NULL,region TEXT NOT NULL,task TEXT NOT NULL,request TEXT NOT NULL,targets TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,task));
        CREATE TABLE IF NOT EXISTS elbv2_autoscaling_updates(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,revision INTEGER NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,targets TEXT NOT NULL,PRIMARY KEY(account,region,owner));
        CREATE TABLE IF NOT EXISTS elbv2_certificates(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS elbv2_roles(arn TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,role_id TEXT,role_arn TEXT);
        CREATE TABLE IF NOT EXISTS elbv2_networks(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS elbv2_resources (
            account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,
            PRIMARY KEY(account,region,kind,arn)
        );
        CREATE INDEX IF NOT EXISTS elbv2_listener_port ON elbv2_resources(
            account,region,json_extract(document,'$.LoadBalancerArn'),json_extract(document,'$.Port')
        ) WHERE kind='listener';
        CREATE TABLE IF NOT EXISTS elbv2_group_cookies (
            token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,load_balancer TEXT NOT NULL,target_group TEXT NOT NULL,
            lb_kind TEXT NOT NULL DEFAULT 'loadbalancer' CHECK(lb_kind='loadbalancer'),
            tg_kind TEXT NOT NULL DEFAULT 'targetgroup' CHECK(tg_kind='targetgroup'),
            refreshed INTEGER NOT NULL,expires INTEGER NOT NULL,
            FOREIGN KEY(account,region,lb_kind,load_balancer) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE,
            FOREIGN KEY(account,region,tg_kind,target_group) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS elbv2_group_cookie_expiry ON elbv2_group_cookies(expires);
        CREATE TABLE IF NOT EXISTS elbv2_target_cookies (
            token TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,load_balancer TEXT NOT NULL,target_group TEXT NOT NULL,
            lb_kind TEXT NOT NULL DEFAULT 'loadbalancer' CHECK(lb_kind='loadbalancer'),
            tg_kind TEXT NOT NULL DEFAULT 'targetgroup' CHECK(tg_kind='targetgroup'),
            target TEXT NOT NULL,app_cookie TEXT NOT NULL,refreshed INTEGER NOT NULL,expires INTEGER NOT NULL,
            PRIMARY KEY(token,target_group),
            FOREIGN KEY(account,region,lb_kind,load_balancer) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE,
            FOREIGN KEY(account,region,tg_kind,target_group) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS elbv2_target_cookie_expiry ON elbv2_target_cookies(expires);")?;
        #[cfg(feature = "elbv2")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('elbv2_certificates') WHERE name='service')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE elbv2_certificates ADD COLUMN service TEXT NOT NULL DEFAULT 'acm'")?;
        }
        #[cfg(feature = "elbv2")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elbv2_request_counts (
            account TEXT NOT NULL,region TEXT NOT NULL,load_balancer TEXT NOT NULL,target_group TEXT NOT NULL,
            lb_kind TEXT NOT NULL DEFAULT 'loadbalancer' CHECK(lb_kind='loadbalancer'),
            tg_kind TEXT NOT NULL DEFAULT 'targetgroup' CHECK(tg_kind='targetgroup'),
            slot INTEGER NOT NULL,value REAL NOT NULL,
            PRIMARY KEY(account,region,load_balancer,target_group,slot),
            FOREIGN KEY(account,region,lb_kind,load_balancer) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE,
            FOREIGN KEY(account,region,tg_kind,target_group) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE
        );")?;
        #[cfg(feature = "elbv2")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elbv2_metric_pending (
            id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,load_balancer TEXT NOT NULL,target_group TEXT NOT NULL,
            lb_kind TEXT NOT NULL DEFAULT 'loadbalancer' CHECK(lb_kind='loadbalancer'),
            tg_kind TEXT NOT NULL DEFAULT 'targetgroup' CHECK(tg_kind='targetgroup'),
            slot INTEGER NOT NULL,document TEXT NOT NULL,available INTEGER NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY(account,region,lb_kind,load_balancer) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE,
            FOREIGN KEY(account,region,tg_kind,target_group) REFERENCES elbv2_resources(account,region,kind,arn) ON DELETE CASCADE
        );")?;
        #[cfg(feature = "ec2")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ec2_metric_samples (
            account TEXT NOT NULL,region TEXT NOT NULL,instance TEXT NOT NULL,
            kind TEXT NOT NULL DEFAULT 'instance' CHECK(kind='instance'),document TEXT NOT NULL,published TEXT NOT NULL DEFAULT '{}',
            PRIMARY KEY(account,region,instance),
            FOREIGN KEY(account,region,kind,instance) REFERENCES ec2_resources(account,region,kind,id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS ec2_metric_pending (
            id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,instance TEXT NOT NULL,
            slot INTEGER NOT NULL,document TEXT NOT NULL,available INTEGER NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0,
            FOREIGN KEY(account,region,instance) REFERENCES ec2_metric_samples(account,region,instance) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS ec2_metric_buckets (
            account TEXT NOT NULL,region TEXT NOT NULL,instance TEXT NOT NULL,period INTEGER NOT NULL,slot INTEGER NOT NULL,dimensions TEXT NOT NULL,
            weight REAL NOT NULL,cpu_sum REAL NOT NULL,cpu_min REAL NOT NULL,cpu_max REAL NOT NULL,bytes_in REAL NOT NULL,bytes_out REAL NOT NULL,
            PRIMARY KEY(account,region,instance,period,slot,dimensions),
            FOREIGN KEY(account,region,instance) REFERENCES ec2_metric_samples(account,region,instance) ON DELETE CASCADE
        );")?;
        #[cfg(feature = "autoscaling")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS autoscaling_target_references(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS autoscaling_alarm_receipts (
            account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,batch TEXT NOT NULL,document TEXT NOT NULL,
            PRIMARY KEY(account,region,id)
        );
        CREATE TABLE IF NOT EXISTS autoscaling_alarm_cleanup (
            account TEXT NOT NULL,region TEXT NOT NULL,policy TEXT NOT NULL,
            PRIMARY KEY(account,region,policy)
        );
        CREATE TABLE IF NOT EXISTS autoscaling_eks_owners(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,group_name TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner));
        CREATE TABLE IF NOT EXISTS autoscaling_eks_requests(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,sequence INTEGER NOT NULL,response TEXT NOT NULL,finished INTEGER NOT NULL,PRIMARY KEY(account,region,owner));
        CREATE TABLE IF NOT EXISTS autoscaling_launch_configurations (
            account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,
            PRIMARY KEY(account,region,name)
        );
        CREATE TABLE IF NOT EXISTS autoscaling_account_settings (
            account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,value TEXT NOT NULL,
            PRIMARY KEY(account,region,name)
        );
        CREATE TABLE IF NOT EXISTS autoscaling_groups (
            account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,
            PRIMARY KEY(account,region,name)
        );
        CREATE INDEX IF NOT EXISTS autoscaling_metrics_due ON autoscaling_groups(COALESCE(json_extract(internal,'$.metricMinute'),-1))
            WHERE json_array_length(document,'$.EnabledMetrics')>0;
        CREATE TABLE IF NOT EXISTS autoscaling_notifications (
            account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,topic TEXT NOT NULL,types TEXT NOT NULL,
            PRIMARY KEY(account,region,group_name,topic),
            FOREIGN KEY(account,region,group_name) REFERENCES autoscaling_groups(account,region,name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS autoscaling_notification_outbox (
            id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,topic TEXT NOT NULL,document TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0,available INTEGER NOT NULL DEFAULT 0,last_error TEXT NOT NULL DEFAULT ''
        );
        CREATE INDEX IF NOT EXISTS autoscaling_notification_ready ON autoscaling_notification_outbox(available,id);
        CREATE TABLE IF NOT EXISTS autoscaling_refreshes (
            id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,document TEXT NOT NULL,internal TEXT NOT NULL,
            FOREIGN KEY(account,region,group_name) REFERENCES autoscaling_groups(account,region,name) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS autoscaling_refresh_scope ON autoscaling_refreshes(account,region,group_name);
        CREATE TABLE IF NOT EXISTS autoscaling_activities (
            id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,document TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS autoscaling_activity_scope ON autoscaling_activities(account,region,group_name);
        CREATE TABLE IF NOT EXISTS autoscaling_policies (
            account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,name TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,
            PRIMARY KEY(account,region,group_name,name),UNIQUE(arn),
            FOREIGN KEY(account,region,group_name) REFERENCES autoscaling_groups(account,region,name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS autoscaling_alarm_updates (
            account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,name TEXT NOT NULL,
            policy TEXT NOT NULL,token TEXT NOT NULL,document TEXT NOT NULL,
            PRIMARY KEY(account,region,group_name),UNIQUE(token),
            FOREIGN KEY(account,region,group_name) REFERENCES autoscaling_groups(account,region,name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS autoscaling_schedules (
            account TEXT NOT NULL,region TEXT NOT NULL,group_name TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,due INTEGER,
            PRIMARY KEY(account,region,group_name,name),
            FOREIGN KEY(account,region,group_name) REFERENCES autoscaling_groups(account,region,name) ON DELETE CASCADE
        );")?;
        #[cfg(any(feature = "autoscaling", feature = "eks"))]
        if connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='autoscaling_groups')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("CREATE TABLE IF NOT EXISTS autoscaling_roles(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,role_arn TEXT NOT NULL,role_id TEXT);")?;
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('autoscaling_groups') WHERE name='role_token')", [], |r| r.get::<_,bool>(0))? {
                connection.execute_batch("ALTER TABLE autoscaling_groups ADD COLUMN role_token TEXT")?;
            }
        }

        #[cfg(feature = "autoscaling")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('autoscaling_policies') WHERE name='remote_cloudwatch')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE autoscaling_policies ADD COLUMN remote_cloudwatch INTEGER NOT NULL DEFAULT 0;")?;
        }
        #[cfg(feature = "autoscaling")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('autoscaling_policies') WHERE name='cloudwatch_revision')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE autoscaling_policies ADD COLUMN cloudwatch_revision TEXT NOT NULL DEFAULT '';")?;
        }
        #[cfg(all(feature = "autoscaling", feature = "cloudwatch"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS autoscaling_policy_alarms (
            account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,policy TEXT NOT NULL,direction TEXT NOT NULL,
            PRIMARY KEY(account,region,name),UNIQUE(policy,direction),
            FOREIGN KEY(policy) REFERENCES autoscaling_policies(arn) ON DELETE CASCADE,
            FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE
        );")?;
        #[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS apigateway_domains(
            account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL,
            PRIMARY KEY(account,region,name)
        );
        CREATE INDEX IF NOT EXISTS apigateway_domain_hosts ON apigateway_domains(name COLLATE NOCASE);
        CREATE TABLE IF NOT EXISTS apigateway_routing_rules(
            account TEXT NOT NULL, region TEXT NOT NULL, domain TEXT NOT NULL, id TEXT NOT NULL,
            priority INTEGER NOT NULL, document TEXT NOT NULL,
            PRIMARY KEY(account,region,domain,id), UNIQUE(account,region,domain,priority),
            FOREIGN KEY(account,region,domain) REFERENCES apigateway_domains(account,region,name) ON DELETE CASCADE
        );
        ")?;
        #[cfg(feature = "apigateway")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS rest_gateway_apis (
            id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, document TEXT NOT NULL, disabled INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS rest_gateway_scope ON rest_gateway_apis(account,region,id);
        CREATE TABLE IF NOT EXISTS rest_gateway_accounts(
            account TEXT NOT NULL, region TEXT NOT NULL, cloudwatch_role TEXT NOT NULL,
            PRIMARY KEY(account,region)
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_remote_balancers(
            arn TEXT PRIMARY KEY, kind TEXT NOT NULL, vpc TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_vpc_links(
            account TEXT NOT NULL, region TEXT NOT NULL, id TEXT NOT NULL, document TEXT NOT NULL,
            PRIMARY KEY(account,region,id)
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_mappings(
            account TEXT NOT NULL, region TEXT NOT NULL, domain TEXT NOT NULL, id TEXT NOT NULL,
            api TEXT NOT NULL REFERENCES rest_gateway_apis(id) ON DELETE CASCADE, document TEXT NOT NULL,
            PRIMARY KEY(account,region,domain,id),
            FOREIGN KEY(account,region,domain) REFERENCES apigateway_domains(account,region,name) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_backends (
            api TEXT NOT NULL REFERENCES rest_gateway_apis(id) ON DELETE CASCADE,
            service TEXT NOT NULL, remote INTEGER NOT NULL, PRIMARY KEY(api,service)
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_usage_resources (
            id TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, kind TEXT NOT NULL, document TEXT NOT NULL, created_day TEXT NOT NULL DEFAULT (date('now')), PRIMARY KEY(account,region,id)
        );
        CREATE INDEX IF NOT EXISTS rest_gateway_usage_scope ON rest_gateway_usage_resources(account,region,kind,id);
        CREATE UNIQUE INDEX IF NOT EXISTS rest_gateway_key_values ON rest_gateway_usage_resources(account,region,json_extract(document,'$.value')) WHERE kind='apikeys';
        CREATE TABLE IF NOT EXISTS rest_gateway_plan_keys (
            account TEXT NOT NULL,region TEXT NOT NULL,plan TEXT NOT NULL,key TEXT NOT NULL,
            PRIMARY KEY(account,region,plan,key),
            FOREIGN KEY(account,region,plan) REFERENCES rest_gateway_usage_resources(account,region,id) ON DELETE CASCADE,
            FOREIGN KEY(account,region,key) REFERENCES rest_gateway_usage_resources(account,region,id) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_usage (
            account TEXT NOT NULL,region TEXT NOT NULL,plan TEXT NOT NULL,key TEXT NOT NULL,day TEXT NOT NULL,used INTEGER NOT NULL,credit INTEGER NOT NULL,
            PRIMARY KEY(account,region,plan,key,day), FOREIGN KEY(account,region,plan,key) REFERENCES rest_gateway_plan_keys(account,region,plan,key) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_throttle (
            account TEXT NOT NULL,region TEXT NOT NULL,plan TEXT NOT NULL,key TEXT NOT NULL,scope TEXT NOT NULL,tokens REAL NOT NULL,updated INTEGER NOT NULL,
            PRIMARY KEY(account,region,plan,key,scope), FOREIGN KEY(account,region,plan,key) REFERENCES rest_gateway_plan_keys(account,region,plan,key) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_jwks (issuer TEXT PRIMARY KEY,document TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS rest_gateway_authorizer_generations (
            api TEXT NOT NULL REFERENCES rest_gateway_apis(id) ON DELETE CASCADE,
            stage TEXT NOT NULL, generation TEXT NOT NULL, PRIMARY KEY(api,stage)
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_authorizer_cache (
            api TEXT NOT NULL, stage TEXT NOT NULL, key TEXT NOT NULL,
            document TEXT NOT NULL, expires INTEGER NOT NULL, PRIMARY KEY(api,stage,key),
            FOREIGN KEY(api,stage) REFERENCES rest_gateway_authorizer_generations(api,stage) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS rest_gateway_resources (
            api TEXT NOT NULL REFERENCES rest_gateway_apis(id) ON DELETE CASCADE,
            kind TEXT NOT NULL, id TEXT NOT NULL, document TEXT NOT NULL, snapshot TEXT,
            PRIMARY KEY(api,kind,id)
        );",
        )?;
        #[cfg(feature = "apigatewayv2")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS apigateway_apis (
            id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, document TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS apigateway_portal_resources(
            account TEXT NOT NULL, region TEXT NOT NULL, kind TEXT NOT NULL, parent TEXT NOT NULL,
            id TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(account,region,kind,parent,id)
        );
        CREATE TABLE IF NOT EXISTS apigateway_api_mappings(
            account TEXT NOT NULL, region TEXT NOT NULL, domain TEXT NOT NULL, id TEXT NOT NULL,
            api TEXT NOT NULL REFERENCES apigateway_apis(id) ON DELETE CASCADE, document TEXT NOT NULL,
            PRIMARY KEY(account,region,domain,id),
            FOREIGN KEY(account,region,domain) REFERENCES apigateway_domains(account,region,name) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS apigateway_scope ON apigateway_apis(account,region,id);
        CREATE TABLE IF NOT EXISTS apigateway_throttle (
            api TEXT NOT NULL REFERENCES apigateway_apis(id) ON DELETE CASCADE,
            stage TEXT NOT NULL,route TEXT NOT NULL,tokens REAL NOT NULL,updated INTEGER NOT NULL,
            PRIMARY KEY(api,stage,route)
        );
        CREATE TABLE IF NOT EXISTS apigateway_lambda_backends (
            api TEXT PRIMARY KEY REFERENCES apigateway_apis(id) ON DELETE CASCADE,
            remote INTEGER NOT NULL
        );
        CREATE TABLE IF NOT EXISTS apigateway_vpc_links(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,vpc TEXT NOT NULL,document TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS apigateway_networks(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS apigateway_remote_listeners(arn TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS apigateway_remote_cloudmap(arn TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS apigateway_jwks (issuer TEXT PRIMARY KEY,document TEXT NOT NULL,expires INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS apigateway_cognito_backends (issuer TEXT PRIMARY KEY,remote INTEGER NOT NULL);
        CREATE TABLE IF NOT EXISTS apigateway_authorizer_generations (
            api TEXT NOT NULL REFERENCES apigateway_apis(id) ON DELETE CASCADE,
            stage TEXT NOT NULL, generation TEXT NOT NULL, PRIMARY KEY(api,stage)
        );
        CREATE TABLE IF NOT EXISTS apigateway_authorizer_cache (
            api TEXT NOT NULL, stage TEXT NOT NULL, key TEXT NOT NULL,
            document TEXT NOT NULL, expires INTEGER NOT NULL,
            PRIMARY KEY(api,stage,key),
            FOREIGN KEY(api,stage) REFERENCES apigateway_authorizer_generations(api,stage) ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS apigateway_resources (
            api TEXT NOT NULL REFERENCES apigateway_apis(id) ON DELETE CASCADE,
            kind TEXT NOT NULL, id TEXT NOT NULL, document TEXT NOT NULL, snapshot TEXT,
            PRIMARY KEY(api,kind,id)
        );",
        )?;
        #[cfg(any(feature = "apigateway", feature = "apigatewayv2"))]
        {
            // Include persisted mappings even when a module was removed between restarts.
            let mut sources = Vec::new();
            for (table, rest) in [("rest_gateway_mappings", 1), ("apigateway_api_mappings", 0)] {
                if connection.table_exists(None, table)? {
                    sources.push(format!("SELECT account,region,domain,id,api,document,{rest} AS rest FROM {table}"));
                }
            }
            connection.execute_batch(&format!("CREATE TEMP VIEW gateway_mappings AS {}", sources.join(" UNION ALL ")))?;
        }
        #[cfg(feature = "s3")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS s3_buckets (
                name TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                created INTEGER NOT NULL,
                configuration TEXT NOT NULL
            );
            UPDATE s3_buckets SET region='eu-west-1' WHERE region='EU';
            UPDATE s3_buckets SET configuration=json_set(configuration,'$.identity',lower(hex(randomblob(16)))) WHERE json_type(configuration,'$.identity') IS NULL;
            CREATE TABLE IF NOT EXISTS s3_metadata_tables(
                destination TEXT NOT NULL, namespace TEXT NOT NULL, name TEXT NOT NULL, arn TEXT NOT NULL,
                PRIMARY KEY(destination,namespace,name)
            );
            CREATE TABLE IF NOT EXISTS s3_inventory(bucket TEXT NOT NULL REFERENCES s3_buckets(name) ON DELETE CASCADE,id TEXT NOT NULL,document TEXT NOT NULL,next_run INTEGER NOT NULL,last_run INTEGER,last_error TEXT,PRIMARY KEY(bucket,id));
            CREATE INDEX IF NOT EXISTS s3_inventory_due ON s3_inventory(next_run,bucket,id);
            CREATE TABLE IF NOT EXISTS s3_inventory_reports(bucket TEXT NOT NULL,configuration_id TEXT NOT NULL,run TEXT NOT NULL,created INTEGER NOT NULL,document TEXT NOT NULL,cursor INTEGER NOT NULL DEFAULT 0,part INTEGER NOT NULL DEFAULT 0,files TEXT NOT NULL DEFAULT '[]',PRIMARY KEY(bucket,configuration_id),FOREIGN KEY(bucket,configuration_id) REFERENCES s3_inventory(bucket,id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS s3_inventory_report_items(bucket TEXT NOT NULL,configuration_id TEXT NOT NULL,seq INTEGER NOT NULL,row TEXT NOT NULL,PRIMARY KEY(bucket,configuration_id,seq),FOREIGN KEY(bucket,configuration_id) REFERENCES s3_inventory_reports(bucket,configuration_id) ON DELETE CASCADE);
            CREATE TABLE IF NOT EXISTS s3_objects (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                bucket TEXT NOT NULL REFERENCES s3_buckets(name) ON DELETE CASCADE,
                key TEXT NOT NULL,
                version TEXT NOT NULL,
                deleted INTEGER NOT NULL,
                body BLOB NOT NULL,
                size INTEGER,
                modified INTEGER NOT NULL,
                etag TEXT NOT NULL,
                headers TEXT NOT NULL,
                tags TEXT NOT NULL,
                UNIQUE(bucket,key,version)
            );
            CREATE TABLE IF NOT EXISTS s3_renames (
                bucket TEXT NOT NULL REFERENCES s3_buckets(name) ON DELETE CASCADE,
                token TEXT NOT NULL, request TEXT NOT NULL, PRIMARY KEY(bucket,token)
            );
            CREATE TABLE IF NOT EXISTS s3_annotations (
                object_id INTEGER NOT NULL REFERENCES s3_objects(id) ON DELETE CASCADE,
                name TEXT NOT NULL, body BLOB NOT NULL, size INTEGER NOT NULL,
                modified INTEGER NOT NULL, etag TEXT NOT NULL, headers TEXT NOT NULL,
                PRIMARY KEY(object_id,name)
            );
            CREATE INDEX IF NOT EXISTS s3_object_keys ON s3_objects(bucket,key,id);
            CREATE TABLE IF NOT EXISTS s3_uploads (
                id TEXT PRIMARY KEY,
                bucket TEXT NOT NULL REFERENCES s3_buckets(name) ON DELETE CASCADE,
                key TEXT NOT NULL,
                created INTEGER NOT NULL,
                headers TEXT NOT NULL,
                tags TEXT NOT NULL,
                algorithm TEXT NOT NULL,
                checksum_type TEXT NOT NULL,
                algorithm_explicit INTEGER NOT NULL DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS s3_upload_keys ON s3_uploads(bucket,key,id);
            CREATE TABLE IF NOT EXISTS s3_upload_parts (
                upload_id TEXT NOT NULL REFERENCES s3_uploads(id) ON DELETE CASCADE,
                number INTEGER NOT NULL,
                body BLOB NOT NULL,
                size INTEGER,
                etag TEXT NOT NULL,
                checksum TEXT NOT NULL,
                modified INTEGER NOT NULL,
                PRIMARY KEY(upload_id,number)
            );
            CREATE TABLE IF NOT EXISTS s3_object_parts (
                object_id INTEGER NOT NULL REFERENCES s3_objects(id) ON DELETE CASCADE,
                number INTEGER NOT NULL,
                size INTEGER NOT NULL,
                checksum TEXT NOT NULL,
                PRIMARY KEY(object_id,number)
            );",
        )?;
        #[cfg(feature = "s3")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS s3_notification_sequences (bucket TEXT NOT NULL REFERENCES s3_buckets(name) ON DELETE CASCADE,key TEXT NOT NULL,sequence INTEGER NOT NULL,PRIMARY KEY(bucket,key));
        CREATE TABLE IF NOT EXISTS s3_notifications (id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,target TEXT NOT NULL,document TEXT NOT NULL,available INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT);
        CREATE INDEX IF NOT EXISTS s3_notifications_due ON s3_notifications(available);")?;
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_objects') WHERE name='noncurrent_at')",[],|r|r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN IMMEDIATE;
                ALTER TABLE s3_objects ADD COLUMN noncurrent_at INTEGER;
                UPDATE s3_objects SET noncurrent_at=(SELECT newer.modified FROM s3_objects newer WHERE newer.bucket=s3_objects.bucket AND newer.key=s3_objects.key AND newer.id>s3_objects.id ORDER BY newer.id LIMIT 1);
                COMMIT;")?;
        }
        #[cfg(feature = "s3")]
        connection.execute_batch("CREATE INDEX IF NOT EXISTS s3_noncurrent_expiration ON s3_objects(bucket,noncurrent_at,key);
            CREATE INDEX IF NOT EXISTS s3_current_expiration ON s3_objects(bucket,modified,key);
            CREATE INDEX IF NOT EXISTS s3_delete_markers ON s3_objects(bucket,key) WHERE deleted=1;
            CREATE INDEX IF NOT EXISTS s3_upload_expiration ON s3_uploads(bucket,created,id,key);
            CREATE TABLE IF NOT EXISTS s3_lifecycle_cursor(singleton INTEGER PRIMARY KEY CHECK(singleton=1),bucket TEXT NOT NULL);")?;
        #[cfg(feature = "s3")]
        for table in ["s3_objects", "s3_upload_parts"] {
            let mut statement = connection.prepare(&format!("PRAGMA table_info({table})"))?;
            let columns = statement
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<Result<Vec<_>, _>>()?;
            if !columns.iter().any(|name| name == "size") {
                connection.execute(&format!("ALTER TABLE {table} ADD COLUMN size INTEGER"), [])?;
            }
        }
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_objects') WHERE name='acl')", [], |row| row.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE s3_objects ADD COLUMN acl TEXT", [])?;
        }
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_objects') WHERE name='restored_until')", [], |row| row.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE s3_objects ADD COLUMN restored_until INTEGER", [])?;
        }
        #[cfg(feature = "s3")]
        connection.execute("CREATE INDEX IF NOT EXISTS s3_restore_expiry ON s3_objects(restored_until) WHERE restored_until IS NOT NULL", [])?;
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_objects') WHERE name='access_tier')", [], |row| row.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE s3_objects ADD COLUMN access_tier TEXT", [])?;
        }
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_objects') WHERE name='accessed')", [], |row| row.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE s3_objects ADD COLUMN accessed INTEGER", [])?;
        }
        #[cfg(feature = "s3")]
        connection.execute_batch(r#"CREATE INDEX IF NOT EXISTS s3_objects_tiering ON s3_objects(bucket,id)
            WHERE deleted=0 AND coalesce(size,length(body))>=131072 AND json_extract(headers,'$."x-amz-storage-class"')='INTELLIGENT_TIERING';"#)?;
        #[cfg(feature = "s3")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('s3_uploads') WHERE name='algorithm_explicit')", [], |row| row.get::<_, bool>(0))? {
            // Existing uploads used their stored algorithm as an explicit constraint.
            connection.execute("ALTER TABLE s3_uploads ADD COLUMN algorithm_explicit INTEGER NOT NULL DEFAULT 1", [])?;
        }
        #[cfg(feature = "elasticache")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elasticache_resources (account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,kind,name)); CREATE TABLE IF NOT EXISTS elasticache_networks(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL); CREATE TABLE IF NOT EXISTS elasticache_roles(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL);")?;
        #[cfg(feature = "elasticache")]
        connection.execute_batch("CREATE INDEX IF NOT EXISTS elasticache_update_actions_due ON elasticache_resources(json_extract(document,'$.Local.Next'),name) WHERE kind='updateaction' AND json_extract(document,'$.UpdateActionStatus') IN ('waiting-to-start','in-progress','stopping');")?;
        #[cfg(feature = "elasticache")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elasticache_events(id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,source TEXT NOT NULL,name TEXT NOT NULL,time INTEGER NOT NULL,message TEXT NOT NULL); CREATE INDEX IF NOT EXISTS elasticache_events_scope ON elasticache_events(account,region,id); CREATE INDEX IF NOT EXISTS elasticache_events_time ON elasticache_events(time);")?;
        #[cfg(feature = "rdsdata")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS rdsdata_owners(account TEXT NOT NULL,region TEXT NOT NULL,service TEXT NOT NULL,arn TEXT NOT NULL,local INTEGER NOT NULL,PRIMARY KEY(account,region,service,arn)); CREATE TABLE IF NOT EXISTS rdsdata_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));")?;
        #[cfg(feature = "rds")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS rds_resources (account TEXT NOT NULL, region TEXT NOT NULL, kind TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(account,region,kind,name)); CREATE TABLE IF NOT EXISTS rds_networks(token TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL); CREATE TABLE IF NOT EXISTS rds_credentials(token TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL); CREATE TABLE IF NOT EXISTS rds_roles(token TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL);")?;
        #[cfg(feature = "elasticache")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS elasticache_log_sources (
            account TEXT NOT NULL, region TEXT NOT NULL, instance TEXT NOT NULL,
            name TEXT NOT NULL, file_identity TEXT NOT NULL DEFAULT '', offset INTEGER NOT NULL DEFAULT 0,
            archived INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(account,region,instance)
        );")?;
        #[cfg(feature = "rds")]
        crate::rds::events::initialize(&connection)?;
        #[cfg(feature = "rds")]
        connection.execute_batch("CREATE INDEX IF NOT EXISTS rds_pending_maintenance ON rds_resources(account,region,kind,name) WHERE json_array_length(document,'$.Local.PendingMaintenanceActions')>0 AND kind IN ('cluster','db')")?;
        // Preserve pending PostgreSQL output when Logs is temporarily omitted.
        #[cfg(feature = "rds")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS rds_log_sources (
            account TEXT NOT NULL, region TEXT NOT NULL, instance TEXT NOT NULL,
            name TEXT NOT NULL, file_identity TEXT NOT NULL DEFAULT '', offset INTEGER NOT NULL DEFAULT 0,
            archived INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(account,region,instance)
        );")?;
        #[cfg(feature = "rds")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('rds_log_sources') WHERE name='kind')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE rds_log_sources ADD COLUMN kind TEXT NOT NULL DEFAULT 'instance'")?;
        }
        #[cfg(feature = "rds")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('rds_log_sources') WHERE name='log_type')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE rds_log_sources ADD COLUMN log_type TEXT NOT NULL DEFAULT 'postgresql'")?;
        }
        #[cfg(all(feature = "discovery", any(feature = "cloudfront", feature = "eks", feature = "ecs", feature = "lambda", feature = "ec2", feature = "msk", feature = "rds", feature = "elasticache", all(feature = "kinesis", feature = "s3"), feature = "route53resolver")))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS native_log_deliveries (
            id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
            log_group TEXT NOT NULL, log_stream TEXT NOT NULL, events TEXT NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, available INTEGER NOT NULL DEFAULT 0
        );
        CREATE INDEX IF NOT EXISTS native_log_delivery_stream ON native_log_deliveries(account,region,log_group,log_stream,id);")?;
        #[cfg(all(feature = "discovery", any(feature = "cloudfront", feature = "eks", feature = "ecs", feature = "lambda", feature = "ec2", feature = "msk", feature = "rds", feature = "elasticache", all(feature = "kinesis", feature = "s3"), feature = "route53resolver")))]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('native_log_deliveries') WHERE name='recreate_destination')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE native_log_deliveries ADD COLUMN recreate_destination INTEGER NOT NULL DEFAULT 1")?;
        }
        #[cfg(all(feature = "discovery", any(feature = "cloudfront", feature = "eks", feature = "ecs", feature = "lambda", feature = "ec2", feature = "msk", feature = "rds", feature = "elasticache", all(feature = "kinesis", feature = "s3"), feature = "route53resolver")))]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('native_log_deliveries') WHERE name='create_stream')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE native_log_deliveries ADD COLUMN create_stream INTEGER NOT NULL DEFAULT 0")?;
        }
        #[cfg(feature = "logs")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS logs_iam_sources (
                account TEXT NOT NULL, partition TEXT NOT NULL, identity_id TEXT NOT NULL,
                source TEXT NOT NULL, PRIMARY KEY(account,partition,identity_id)
            );
            CREATE TABLE IF NOT EXISTS logs_groups (
                id TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                tags TEXT NOT NULL,
                UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS logs_syslog_configurations (
                group_id TEXT PRIMARY KEY REFERENCES logs_groups(id) ON DELETE CASCADE,
                document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS logs_anomaly_detectors(
                arn TEXT NOT NULL PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                document TEXT NOT NULL,tags TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS logs_anomaly_group ON logs_anomaly_detectors(group_id);
            CREATE INDEX IF NOT EXISTS logs_anomaly_scope ON logs_anomaly_detectors(account,region);
            CREATE TABLE IF NOT EXISTS logs_anomaly_patterns(
                detector TEXT NOT NULL REFERENCES logs_anomaly_detectors(arn) ON DELETE CASCADE,
                pattern_id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(detector,pattern_id));
            CREATE TABLE IF NOT EXISTS logs_anomalies(
                detector TEXT NOT NULL REFERENCES logs_anomaly_detectors(arn) ON DELETE CASCADE,
                id TEXT NOT NULL,pattern_id TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(detector,id),UNIQUE(detector,pattern_id));
            CREATE TABLE IF NOT EXISTS logs_resource_policy_revisions (
                account TEXT NOT NULL,region TEXT NOT NULL,prefix TEXT NOT NULL,issued INTEGER NOT NULL,
                PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS logs_storage_tier_policies (
                account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS logs_account_policies (
                account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,PRIMARY KEY(account,region,kind,name)
            );
            CREATE TABLE IF NOT EXISTS logs_resource_policies (
                account TEXT NOT NULL,region TEXT NOT NULL,scope TEXT NOT NULL,
                name TEXT NOT NULL,document TEXT NOT NULL,
                group_id TEXT UNIQUE REFERENCES logs_groups(id) ON DELETE CASCADE,
                PRIMARY KEY(account,region,scope,name)
            );
            CREATE TABLE IF NOT EXISTS logs_scheduled_queries (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,next_run INTEGER,UNIQUE(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS logs_scheduled_due ON logs_scheduled_queries(next_run,id) WHERE next_run IS NOT NULL;
            CREATE TABLE IF NOT EXISTS logs_scheduled_query_history (
                id TEXT PRIMARY KEY,scheduled_query_id TEXT NOT NULL REFERENCES logs_scheduled_queries(id) ON DELETE CASCADE,
                triggered INTEGER NOT NULL,document TEXT NOT NULL,runtime TEXT NOT NULL DEFAULT '{}',
                UNIQUE(scheduled_query_id,triggered)
            );
            CREATE INDEX IF NOT EXISTS logs_scheduled_history_time ON logs_scheduled_query_history(scheduled_query_id,triggered,id);
            CREATE INDEX IF NOT EXISTS logs_scheduled_history_expiration ON logs_scheduled_query_history(triggered);
            CREATE INDEX IF NOT EXISTS logs_scheduled_history_phase ON logs_scheduled_query_history(json_extract(runtime,'$.phase'),triggered,id);
            CREATE TABLE IF NOT EXISTS logs_lookup_keys (
                account TEXT NOT NULL,region TEXT NOT NULL,material BLOB NOT NULL,
                PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS logs_lookup_tables (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS logs_queries (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,
                created INTEGER NOT NULL,started INTEGER,expires INTEGER NOT NULL,
                status TEXT NOT NULL,request TEXT NOT NULL,statistics TEXT NOT NULL,error TEXT
            );
            CREATE INDEX IF NOT EXISTS logs_query_scope ON logs_queries(account,region,created,id);
            CREATE INDEX IF NOT EXISTS logs_query_pending ON logs_queries(created,id) WHERE status IN ('Scheduled','Running');
            CREATE INDEX IF NOT EXISTS logs_query_expiration ON logs_queries(expires);
            CREATE TABLE IF NOT EXISTS logs_query_lookups (
                query_id TEXT NOT NULL REFERENCES logs_queries(id) ON DELETE CASCADE,
                name TEXT NOT NULL,body TEXT NOT NULL,PRIMARY KEY(query_id,name)
            );
            CREATE TABLE IF NOT EXISTS logs_query_results (
                query_id TEXT NOT NULL REFERENCES logs_queries(id) ON DELETE CASCADE,
                position INTEGER NOT NULL,document TEXT NOT NULL,PRIMARY KEY(query_id,position)
            );
            CREATE TABLE IF NOT EXISTS logs_delivery_resources (
                account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,tags TEXT NOT NULL,
                PRIMARY KEY(account,region,kind,name)
            );
            CREATE INDEX IF NOT EXISTS logs_delivery_source_arn ON logs_delivery_resources(
                account,json_extract(document,'$.resourceArns[0]')
            ) WHERE kind='delivery-source';
            CREATE INDEX IF NOT EXISTS logs_delivery_destination_arn ON logs_delivery_resources(
                json_extract(document,'$.deliveryDestinationArn')
            ) WHERE kind='delivery';
            CREATE UNIQUE INDEX IF NOT EXISTS logs_delivery_pair ON logs_delivery_resources(
                account,region,json_extract(document,'$.deliverySourceName'),json_extract(document,'$.deliveryDestinationArn')
            ) WHERE kind='delivery';
            CREATE TABLE IF NOT EXISTS logs_query_definitions (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS logs_query_definition_scope ON logs_query_definitions(account,region,id);
            CREATE TABLE IF NOT EXISTS logs_query_definition_tokens (
                account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,
                request TEXT NOT NULL,definition_id TEXT NOT NULL,
                PRIMARY KEY(account,region,token)
            );
            CREATE TABLE IF NOT EXISTS logs_imports (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,source TEXT NOT NULL,
                group_id TEXT NOT NULL,created INTEGER NOT NULL,status TEXT NOT NULL,document TEXT NOT NULL,
                start INTEGER NOT NULL,end INTEGER NOT NULL,high_water INTEGER NOT NULL,
                remote INTEGER NOT NULL DEFAULT 0,
                cursor_time REAL NOT NULL DEFAULT -1,cursor_id INTEGER NOT NULL DEFAULT 0,
                batch INTEGER NOT NULL DEFAULT 1
            );
            CREATE INDEX IF NOT EXISTS logs_import_scope ON logs_imports(account,region,created,id);
            CREATE INDEX IF NOT EXISTS logs_import_active ON logs_imports(status,created);
            CREATE TABLE IF NOT EXISTS logs_import_batches (
                task TEXT NOT NULL REFERENCES logs_imports(id) ON DELETE CASCADE,
                number INTEGER NOT NULL,status TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(task,number)
            );
            CREATE TABLE IF NOT EXISTS logs_export_tasks (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,
                group_id TEXT NOT NULL,stream_prefix TEXT NOT NULL,document TEXT NOT NULL,
                cursor INTEGER NOT NULL DEFAULT 0,high_water INTEGER NOT NULL,
                status TEXT NOT NULL,created INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS logs_exports_scope ON logs_export_tasks(account,region,created,id);
            CREATE TABLE IF NOT EXISTS logs_streams (
                id TEXT PRIMARY KEY,
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                UNIQUE(group_id,name)
            );
            CREATE TABLE IF NOT EXISTS logs_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                stream_id TEXT NOT NULL REFERENCES logs_streams(id) ON DELETE CASCADE,
                timestamp INTEGER NOT NULL,
                ingested INTEGER NOT NULL,
                message TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS logs_objects (
                pointer TEXT PRIMARY KEY,
                event_id INTEGER NOT NULL REFERENCES logs_events(id) ON DELETE CASCADE,
                content BLOB NOT NULL
            );
            CREATE INDEX IF NOT EXISTS logs_objects_event ON logs_objects(event_id);
            CREATE INDEX IF NOT EXISTS logs_event_order ON logs_events(stream_id,timestamp,ingested,id);
            CREATE TABLE IF NOT EXISTS logs_source_schemas (
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                name TEXT NOT NULL, type TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(group_id,name,type)
            );
            CREATE INDEX IF NOT EXISTS logs_source_lookup ON logs_source_schemas(name,type);
            CREATE TABLE IF NOT EXISTS logs_index_policies (
                group_id TEXT PRIMARY KEY REFERENCES logs_groups(id) ON DELETE CASCADE,
                modified INTEGER NOT NULL, document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS logs_field_indexes (
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                field TEXT NOT NULL, scanned INTEGER NOT NULL, first_event INTEGER, last_event INTEGER,
                PRIMARY KEY(group_id,field)
            );
            CREATE TABLE IF NOT EXISTS logs_index_entries (
                event_id INTEGER NOT NULL REFERENCES logs_events(id) ON DELETE CASCADE,
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                field TEXT NOT NULL, value TEXT NOT NULL, expires INTEGER NOT NULL,
                PRIMARY KEY(event_id,field)
            );
            CREATE INDEX IF NOT EXISTS logs_index_lookup ON logs_index_entries(group_id,field,value,event_id);
            CREATE INDEX IF NOT EXISTS logs_index_expiry ON logs_index_entries(expires);
            CREATE TABLE IF NOT EXISTS logs_transformers (
                group_id TEXT PRIMARY KEY REFERENCES logs_groups(id) ON DELETE CASCADE,
                created INTEGER NOT NULL, modified INTEGER NOT NULL, document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS logs_data_protection (
                group_id TEXT PRIMARY KEY REFERENCES logs_groups(id) ON DELETE CASCADE,
                document TEXT NOT NULL, updated INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS logs_original_events (
                event_id INTEGER PRIMARY KEY REFERENCES logs_events(id) ON DELETE CASCADE,
                message TEXT NOT NULL, kms_key TEXT, ciphertext BLOB, encryption_id TEXT,
                message_bytes INTEGER, kms_remote INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS logs_transformed_events (
                event_id INTEGER PRIMARY KEY REFERENCES logs_events(id) ON DELETE CASCADE,
                message TEXT NOT NULL, kms_key TEXT, ciphertext BLOB, encryption_id TEXT,
                message_bytes INTEGER, kms_remote INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS logs_destinations (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,tags TEXT NOT NULL,remote INTEGER NOT NULL DEFAULT 0,
                UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS logs_subscription_filters (
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                name TEXT NOT NULL,document TEXT NOT NULL,disabled_until INTEGER NOT NULL DEFAULT 0,last_error TEXT,
                PRIMARY KEY(group_id,name)
            );
            CREATE TABLE IF NOT EXISTS logs_subscription_pending (
                id INTEGER PRIMARY KEY AUTOINCREMENT,group_id TEXT NOT NULL,name TEXT NOT NULL,
                destination TEXT NOT NULL,partition_key TEXT NOT NULL,payload BLOB NOT NULL,
                created INTEGER NOT NULL,available INTEGER NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,last_error TEXT,
                FOREIGN KEY(group_id,name) REFERENCES logs_subscription_filters(group_id,name) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS logs_subscription_order ON logs_subscription_pending(group_id,name,partition_key,id);
            CREATE TABLE IF NOT EXISTS logs_metric_filters (
                group_id TEXT NOT NULL REFERENCES logs_groups(id) ON DELETE CASCADE,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(group_id,name)
            );
            CREATE TABLE IF NOT EXISTS logs_metric_windows (
                group_id TEXT NOT NULL,
                name TEXT NOT NULL,
                minute INTEGER NOT NULL,
                pending_id INTEGER,
                sample_id INTEGER,
                PRIMARY KEY(group_id,name,minute),
                FOREIGN KEY(group_id,name) REFERENCES logs_metric_filters(group_id,name) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS logs_metric_windows_pending ON logs_metric_windows(pending_id) WHERE pending_id IS NOT NULL;
            CREATE INDEX IF NOT EXISTS logs_metric_windows_time ON logs_metric_windows(minute);
            CREATE TABLE IF NOT EXISTS logs_metric_pending (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                document TEXT NOT NULL
            );",
        )?;
        #[cfg(feature = "logs")]
        crate::logs::lookup::encrypt_legacy(&connection)?;
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_events') WHERE name='kms_key')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE logs_events ADD COLUMN kms_key TEXT;
                ALTER TABLE logs_events ADD COLUMN ciphertext BLOB;
                ALTER TABLE logs_events ADD COLUMN encryption_id TEXT;
                ALTER TABLE logs_events ADD COLUMN message_bytes INTEGER;
                COMMIT;")?;
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_groups') WHERE name='kms_remote')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE logs_groups ADD COLUMN kms_remote INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE logs_groups ADD COLUMN kms_revision TEXT NOT NULL DEFAULT '';
                ALTER TABLE logs_events ADD COLUMN kms_remote INTEGER NOT NULL DEFAULT 0;
                COMMIT;")?;
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_imports') WHERE name='remote')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE logs_imports ADD COLUMN remote INTEGER NOT NULL DEFAULT 0", [])?;
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_events') WHERE name='entity')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE logs_events ADD COLUMN entity TEXT;")?;
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_metric_filters') WHERE name='remote')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE logs_metric_filters ADD COLUMN remote INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE logs_metric_windows ADD COLUMN remote_sample TEXT;
                ALTER TABLE logs_metric_pending ADD COLUMN remote_sample TEXT;
                ALTER TABLE logs_metric_pending ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE logs_metric_pending ADD COLUMN available INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE logs_metric_pending ADD COLUMN last_error TEXT;
                CREATE INDEX logs_metric_remote_order ON logs_metric_pending(account,region,id) WHERE remote_sample IS NOT NULL;
                COMMIT;")?;
        }
        #[cfg(feature = "logs")]
        for table in ["logs_subscription_filters", "logs_subscription_pending"] {
            if !connection.query_row(&format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name='remote')"), [], |r| r.get::<_,bool>(0))? {
                connection.execute_batch(&format!("BEGIN; ALTER TABLE {table} ADD COLUMN remote INTEGER NOT NULL DEFAULT 0; ALTER TABLE {table} ADD COLUMN revision TEXT NOT NULL DEFAULT ''; COMMIT;"))?;
            }
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_subscription_filters') WHERE name='destination_id')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE logs_subscription_filters ADD COLUMN destination_id TEXT;
                ALTER TABLE logs_subscription_pending ADD COLUMN destination_id TEXT REFERENCES logs_destinations(id) ON DELETE CASCADE;
                CREATE INDEX logs_subscription_logical_destination ON logs_subscription_filters(destination_id);
                CREATE INDEX logs_subscription_pending_destination ON logs_subscription_pending(destination_id);
                COMMIT;")?;
        }
        #[cfg(feature = "logs")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('logs_account_policies') WHERE name='subscription')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE logs_account_policies ADD COLUMN subscription TEXT")?;
        }
        #[cfg(all(feature = "ec2", any(feature = "logs", feature = "discovery")))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS ec2_log_sources (
            account TEXT NOT NULL, region TEXT NOT NULL, instance TEXT NOT NULL,
            file_identity TEXT NOT NULL, offset INTEGER NOT NULL, finished INTEGER NOT NULL,
            PRIMARY KEY(account,region,instance)
        );")?;
        #[cfg(all(feature = "ecs", any(feature = "logs", feature = "discovery")))]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS ecs_log_sources (
                container TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                log_group TEXT NOT NULL,
                log_stream TEXT NOT NULL,
                cursors TEXT NOT NULL
            );",
        )?;
        #[cfg(all(feature = "lambda", any(feature = "logs", feature = "discovery")))]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS lambda_native_log_sources (
                container TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                log_group TEXT NOT NULL, log_stream TEXT NOT NULL, cursors TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS lambda_log_provenance (
                account TEXT NOT NULL,region TEXT NOT NULL,log_group TEXT NOT NULL,log_stream TEXT NOT NULL,
                PRIMARY KEY(account,region,log_group,log_stream)
            );
            CREATE TABLE IF NOT EXISTS lambda_log_sources (
                container TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                log_group TEXT NOT NULL,
                log_stream TEXT NOT NULL,
                cursors TEXT NOT NULL
            );
            INSERT OR IGNORE INTO lambda_log_provenance SELECT account,region,log_group,log_stream FROM lambda_log_sources;
            INSERT OR IGNORE INTO lambda_log_provenance SELECT account,region,log_group,log_stream FROM lambda_native_log_sources;",
        )?;
        #[cfg(feature = "lambda")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS lambda_functions (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                version TEXT NOT NULL,
                configuration TEXT NOT NULL,
                next_version INTEGER NOT NULL DEFAULT 0,
                code BLOB NOT NULL,
                tags TEXT NOT NULL,
                PRIMARY KEY(account,region,name,version)
            );
            CREATE TABLE IF NOT EXISTS lambda_capacity_providers (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL, PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS lambda_scaling (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,name,version),
                FOREIGN KEY(account,region,name,version) REFERENCES lambda_functions(account,region,name,version) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS lambda_runtime_management (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,name,version),
                FOREIGN KEY(account,region,name,version) REFERENCES lambda_functions(account,region,name,version) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS lambda_execution_roles (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,version TEXT NOT NULL,
                role TEXT NOT NULL,source TEXT NOT NULL,role_id TEXT,issuer TEXT,
                PRIMARY KEY(account,region,name,version),
                FOREIGN KEY(account,region,name,version) REFERENCES lambda_functions(account,region,name,version) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS lambda_runtime_credentials (
                token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,endpoint TEXT NOT NULL,source TEXT NOT NULL,request TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS lambda_layers (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                version INTEGER NOT NULL, document TEXT NOT NULL, code BLOB NOT NULL,
                uncompressed INTEGER NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
                policy TEXT, revision TEXT,
                PRIMARY KEY(account,region,name,version)
            );
            CREATE TABLE IF NOT EXISTS lambda_url_identities(account TEXT NOT NULL,partition TEXT NOT NULL,id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,id));
            CREATE TABLE IF NOT EXISTS lambda_urls (
                id TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                qualifier TEXT NOT NULL,
                port INTEGER NOT NULL UNIQUE,
                document TEXT NOT NULL,
                UNIQUE(account,region,name,qualifier)
            );
            CREATE TABLE IF NOT EXISTS lambda_policies (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                qualifier TEXT NOT NULL,
                document TEXT NOT NULL,
                revision TEXT NOT NULL,
                PRIMARY KEY(account,region,name,qualifier)
            );
            CREATE TABLE IF NOT EXISTS lambda_recursion_configs (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, mode TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS lambda_reserved_concurrency (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, reserved INTEGER NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS lambda_provisioned_concurrency (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, qualifier TEXT NOT NULL,
                version TEXT NOT NULL, generation TEXT NOT NULL UNIQUE, document TEXT NOT NULL,
                PRIMARY KEY(account,region,name,qualifier)
            );
            CREATE TABLE IF NOT EXISTS lambda_aliases (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                alias TEXT NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(account,region,name,alias)
            );",
        )?;
        #[cfg(feature = "lambda")]
        for table in ["lambda_functions", "lambda_layers"] {
            if !connection.query_row(&format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name='s3_source')"), [], |r| r.get::<_, bool>(0))? {
                let local: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='s3_buckets')", [], |r| r.get(0))?;
                let owner = if local { "local" } else { "s3" };
                connection.execute(&format!("ALTER TABLE {table} ADD COLUMN s3_source TEXT NOT NULL DEFAULT '{owner}'"), [])?;
            }
        }
        #[cfg(feature = "lambda")]
        connection.execute("UPDATE lambda_functions SET configuration=json_set(configuration,'$.LoggingConfig',json_object('LogFormat','Text','LogGroup','/aws/lambda/'||name)) WHERE json_type(configuration,'$.LoggingConfig') IS NULL", [])?;
        #[cfg(feature = "lambda")]
        lambda_targets(&connection)?;
        #[cfg(feature = "lambda")]
        lambda_mapping_topics(&connection)?;
        #[cfg(feature = "lambda")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS lambda_kafka_sources(mapping TEXT PRIMARY KEY REFERENCES lambda_mappings(id) ON DELETE CASCADE,topic_id TEXT,window REAL NOT NULL);
            CREATE TABLE IF NOT EXISTS lambda_kafka_groups(
                mapping TEXT PRIMARY KEY REFERENCES lambda_mappings(id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
                pool TEXT NOT NULL, demand INTEGER NOT NULL DEFAULT 0, busy INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS lambda_kafka_pool ON lambda_kafka_groups(pool);
            CREATE TABLE IF NOT EXISTS lambda_kafka_partitions(mapping TEXT NOT NULL REFERENCES lambda_kafka_sources(mapping) ON DELETE CASCADE,partition INTEGER NOT NULL,checkpoint INTEGER,next_poll REAL NOT NULL DEFAULT 0,pending TEXT NOT NULL DEFAULT '{}',PRIMARY KEY(mapping,partition));")?;
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_kafka_partitions') WHERE name='high_watermark')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE lambda_kafka_partitions ADD COLUMN high_watermark INTEGER", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_kafka_partitions') WHERE name='discard')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE lambda_kafka_partitions ADD COLUMN discard TEXT", [])?;
        }
        #[cfg(feature = "lambda")]
        for column in ["remote_source", "remote_secret", "remote_destination", "destination_cursor"] {
            if !connection.query_row(&format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_kafka_sources') WHERE name='{column}')"), [], |r| r.get::<_,bool>(0))? {
                connection.execute(&format!("ALTER TABLE lambda_kafka_sources ADD COLUMN {column} INTEGER NOT NULL DEFAULT 0"), [])?;
            }
        }
        #[cfg(feature = "lambda")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS lambda_sqs_sources(mapping TEXT PRIMARY KEY REFERENCES lambda_mappings(id) ON DELETE CASCADE,remote INTEGER NOT NULL DEFAULT 0);
            CREATE TABLE IF NOT EXISTS lambda_sqs_settlements(sequence INTEGER PRIMARY KEY AUTOINCREMENT,id TEXT NOT NULL UNIQUE,mapping TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,input TEXT NOT NULL,next_poll REAL NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS lambda_sqs_settlement_mapping ON lambda_sqs_settlements(mapping);")?;
        #[cfg(feature = "lambda")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_sqs_sources') WHERE name='principal')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE lambda_sqs_sources ADD COLUMN principal TEXT",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_sqs_settlements') WHERE name='remote')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE lambda_sqs_settlements ADD COLUMN remote INTEGER NOT NULL DEFAULT 1",[])?;
            }
        }
        #[cfg(feature = "lambda")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS lambda_stream_sources (mapping TEXT PRIMARY KEY REFERENCES lambda_mappings(id) ON DELETE CASCADE,stream INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS lambda_stream_shards (mapping TEXT NOT NULL REFERENCES lambda_stream_sources(mapping) ON DELETE CASCADE,shard TEXT NOT NULL,checkpoint INTEGER NOT NULL DEFAULT 0,window_started REAL,batch_end INTEGER,next_poll REAL NOT NULL DEFAULT 0,done INTEGER NOT NULL DEFAULT 0,PRIMARY KEY(mapping,shard));")?;
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_sources') WHERE name='remote_source')", [], |r|r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_sources ADD COLUMN remote_source TEXT", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_sources') WHERE name='remote_destination')", [], |r|r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_sources ADD COLUMN remote_destination INTEGER NOT NULL DEFAULT 0", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_shards') WHERE name='admitted')", [], |r|r.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_shards ADD COLUMN admitted TEXT NOT NULL DEFAULT '[]'", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_shards') WHERE name='failures')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_shards ADD COLUMN failures INTEGER NOT NULL DEFAULT 0", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_shards') WHERE name='pending')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_shards ADD COLUMN pending TEXT NOT NULL DEFAULT '[]'", [])?;
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_shards') WHERE name='discard')", [], |r| r.get::<_, bool>(0))? {
            connection.execute("ALTER TABLE lambda_stream_shards ADD COLUMN discard TEXT", [])?;
        }
        #[cfg(feature = "lambda")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_stream_shards') WHERE name='filter_checkpoint')", [], |r|r.get::<_,bool>(0))? {
                connection.execute_batch("BEGIN IMMEDIATE;
                    ALTER TABLE lambda_stream_shards ADD COLUMN filter_checkpoint INTEGER NOT NULL DEFAULT 0;
                    UPDATE lambda_stream_shards SET filter_checkpoint=max(checkpoint,COALESCE(batch_end,0));
                    COMMIT;")?;
            }
            connection.execute_batch("CREATE TABLE IF NOT EXISTS lambda_stream_filtered(mapping TEXT NOT NULL,shard TEXT NOT NULL,seq INTEGER NOT NULL,PRIMARY KEY(mapping,shard,seq),FOREIGN KEY(mapping,shard) REFERENCES lambda_stream_shards(mapping,shard) ON DELETE CASCADE);")?;
        }
        #[cfg(feature = "dynamodb")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS dynamodb_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS dynamodb_tables (
                id INTEGER PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                description TEXT NOT NULL,
                tags TEXT NOT NULL,
                UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS dynamodb_replica_scaling (
                table_id INTEGER NOT NULL REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                index_name TEXT NOT NULL DEFAULT '', dimension TEXT NOT NULL, document TEXT NOT NULL,
                last_scaled REAL NOT NULL DEFAULT 0,
                PRIMARY KEY(table_id,index_name,dimension)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS dynamodb_scaling_usage (
                table_id INTEGER NOT NULL REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                index_name TEXT NOT NULL DEFAULT '', dimension TEXT NOT NULL,
                minute INTEGER NOT NULL, units REAL NOT NULL,
                PRIMARY KEY(table_id,index_name,dimension,minute)
            ) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS dynamodb_scaling_due ON dynamodb_scaling_usage(minute);
            CREATE TABLE IF NOT EXISTS dynamodb_global_replicas (
                table_id INTEGER PRIMARY KEY REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                account TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL DEFAULT '2019.11.21'
            );
            CREATE INDEX IF NOT EXISTS dynamodb_global_members ON dynamodb_global_replicas(account,name);
            CREATE TABLE IF NOT EXISTS dynamodb_contributor_insights (
                table_id INTEGER NOT NULL REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                index_name TEXT NOT NULL DEFAULT '', document TEXT NOT NULL,
                PRIMARY KEY(table_id,index_name)
            ) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS dynamodb_kinesis_destinations (
                table_id INTEGER PRIMARY KEY REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                stream_arn TEXT NOT NULL, stream_id INTEGER NOT NULL, status TEXT NOT NULL, precision TEXT NOT NULL,
                description TEXT NOT NULL DEFAULT '', pending_precision TEXT, last_attempt INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS dynamodb_kinesis_records (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                table_id INTEGER NOT NULL REFERENCES dynamodb_kinesis_destinations(table_id) ON DELETE CASCADE,
                stream_arn TEXT NOT NULL, stream_id INTEGER NOT NULL, partition_key TEXT NOT NULL, document TEXT NOT NULL, created REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_kinesis_records_delivery ON dynamodb_kinesis_records(table_id,stream_id,seq);
            CREATE TABLE IF NOT EXISTS dynamodb_items (
                table_id INTEGER NOT NULL REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                key TEXT NOT NULL,
                item TEXT NOT NULL,
                size INTEGER NOT NULL,
                PRIMARY KEY(table_id,key)
            );
            CREATE TABLE IF NOT EXISTS dynamodb_bulk_operations (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, table_arn TEXT NOT NULL, created REAL NOT NULL,
                token TEXT NOT NULL, request TEXT NOT NULL, description TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'IN_PROGRESS', listed INTEGER NOT NULL DEFAULT 0,
                next_attempt REAL NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS dynamodb_bulk_token ON dynamodb_bulk_operations(account,region,token,created);
            CREATE INDEX IF NOT EXISTS dynamodb_bulk_pending ON dynamodb_bulk_operations(next_attempt,id) WHERE status IN ('IN_PROGRESS','CANCELLING');
            CREATE TABLE IF NOT EXISTS dynamodb_bulk_objects (
                operation INTEGER NOT NULL REFERENCES dynamodb_bulk_operations(id) ON DELETE CASCADE,
                position INTEGER NOT NULL, key TEXT NOT NULL, etag TEXT NOT NULL, size INTEGER NOT NULL,
                body BLOB, offset INTEGER NOT NULL DEFAULT 0, records INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL DEFAULT 'NOT_PROCESSED', PRIMARY KEY(operation,position)
            );
            CREATE TABLE IF NOT EXISTS dynamodb_imports (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, table_arn TEXT NOT NULL, created REAL NOT NULL,
                token TEXT NOT NULL, request TEXT NOT NULL, description TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'IN_PROGRESS',
                object_cursor INTEGER NOT NULL DEFAULT -1, object_offset INTEGER NOT NULL DEFAULT 0, object_headers TEXT, last_attempt REAL NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS dynamodb_imports_token ON dynamodb_imports(account,region,token,created);
            CREATE INDEX IF NOT EXISTS dynamodb_imports_listing ON dynamodb_imports(account,region,id);
            CREATE INDEX IF NOT EXISTS dynamodb_imports_pending ON dynamodb_imports(last_attempt,id) WHERE status='IN_PROGRESS';
            CREATE TABLE IF NOT EXISTS dynamodb_import_objects (
                import_id INTEGER NOT NULL REFERENCES dynamodb_imports(id) ON DELETE CASCADE,
                position INTEGER NOT NULL, key TEXT NOT NULL, etag TEXT NOT NULL,
                body BLOB,
                PRIMARY KEY(import_id,position)
            );
            CREATE TABLE IF NOT EXISTS dynamodb_import_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                import_id INTEGER NOT NULL REFERENCES dynamodb_imports(id) ON DELETE CASCADE,
                item TEXT, error TEXT
            );
            CREATE INDEX IF NOT EXISTS dynamodb_import_items_cursor ON dynamodb_import_items(import_id,seq);
            CREATE TABLE IF NOT EXISTS dynamodb_exports (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, table_arn TEXT NOT NULL, created REAL NOT NULL,
                token TEXT NOT NULL, request TEXT NOT NULL, description TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'IN_PROGRESS', cursor INTEGER NOT NULL DEFAULT 0,
                part INTEGER NOT NULL DEFAULT 0, manifest TEXT NOT NULL DEFAULT '',
                last_attempt REAL NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS dynamodb_exports_token ON dynamodb_exports(account,region,token,created);
            CREATE INDEX IF NOT EXISTS dynamodb_exports_listing ON dynamodb_exports(account,region,id);
            CREATE TABLE IF NOT EXISTS dynamodb_export_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                export_id INTEGER NOT NULL REFERENCES dynamodb_exports(id) ON DELETE CASCADE,
                item TEXT NOT NULL, size INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_export_items_cursor ON dynamodb_export_items(export_id,seq);
            CREATE TABLE IF NOT EXISTS dynamodb_backups (
                id INTEGER PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, table_name TEXT NOT NULL, created REAL NOT NULL,
                description TEXT NOT NULL, source_description TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_backups_listing ON dynamodb_backups(account,region,arn);
            CREATE TABLE IF NOT EXISTS dynamodb_backup_items (
                backup_id INTEGER NOT NULL REFERENCES dynamodb_backups(id) ON DELETE CASCADE,
                key TEXT NOT NULL, item TEXT NOT NULL, size INTEGER NOT NULL,
                PRIMARY KEY(backup_id,key)
            );
            CREATE TABLE IF NOT EXISTS dynamodb_pitr (
                table_id INTEGER PRIMARY KEY REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                earliest REAL NOT NULL, days INTEGER NOT NULL, pruned REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dynamodb_pitr_items (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                table_id INTEGER NOT NULL REFERENCES dynamodb_pitr(table_id) ON DELETE CASCADE,
                key TEXT NOT NULL, item TEXT, size INTEGER NOT NULL, created REAL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_pitr_items_lookup ON dynamodb_pitr_items(table_id,key,created,seq);
            CREATE INDEX IF NOT EXISTS dynamodb_pitr_items_pending ON dynamodb_pitr_items(created) WHERE created IS NULL;
            CREATE TABLE IF NOT EXISTS dynamodb_pitr_descriptions (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                table_id INTEGER NOT NULL REFERENCES dynamodb_pitr(table_id) ON DELETE CASCADE,
                description TEXT NOT NULL, created REAL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_pitr_descriptions_lookup ON dynamodb_pitr_descriptions(table_id,created,seq);
            CREATE INDEX IF NOT EXISTS dynamodb_pitr_descriptions_pending ON dynamodb_pitr_descriptions(created) WHERE created IS NULL;
            CREATE TRIGGER IF NOT EXISTS dynamodb_pitr_insert AFTER INSERT ON dynamodb_items BEGIN
                INSERT INTO dynamodb_pitr_items(table_id,key,item,size)
                SELECT NEW.table_id,NEW.key,NEW.item,NEW.size FROM dynamodb_pitr WHERE table_id=NEW.table_id;
            END;
            CREATE TRIGGER IF NOT EXISTS dynamodb_pitr_update AFTER UPDATE ON dynamodb_items WHEN NEW.item!=OLD.item BEGIN
                INSERT INTO dynamodb_pitr_items(table_id,key,item,size)
                SELECT NEW.table_id,NEW.key,NEW.item,NEW.size FROM dynamodb_pitr WHERE table_id=NEW.table_id;
            END;
            CREATE TRIGGER IF NOT EXISTS dynamodb_pitr_delete AFTER DELETE ON dynamodb_items BEGIN
                INSERT INTO dynamodb_pitr_items(table_id,key,item,size)
                SELECT OLD.table_id,OLD.key,NULL,0 FROM dynamodb_pitr WHERE table_id=OLD.table_id;
            END;
            CREATE TRIGGER IF NOT EXISTS dynamodb_pitr_description AFTER UPDATE OF description ON dynamodb_tables WHEN NEW.description!=OLD.description BEGIN
                INSERT INTO dynamodb_pitr_descriptions(table_id,description)
                SELECT NEW.id,NEW.description FROM dynamodb_pitr WHERE table_id=NEW.id;
            END;
            CREATE TABLE IF NOT EXISTS dynamodb_ttl (
                table_id INTEGER PRIMARY KEY REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                attribute TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dynamodb_streams (
                id INTEGER PRIMARY KEY AUTOINCREMENT, table_id INTEGER NOT NULL,
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                arn TEXT NOT NULL UNIQUE, document TEXT NOT NULL, closed REAL,
                trimmed INTEGER NOT NULL DEFAULT 0, last_seq INTEGER NOT NULL DEFAULT 0
            );
            CREATE INDEX IF NOT EXISTS dynamodb_streams_table ON dynamodb_streams(table_id,closed);
            CREATE TABLE IF NOT EXISTS dynamodb_resource_policies (
                arn TEXT PRIMARY KEY,
                table_id INTEGER REFERENCES dynamodb_tables(id) ON DELETE CASCADE,
                stream_id INTEGER REFERENCES dynamodb_streams(id) ON DELETE CASCADE,
                policy TEXT, revision TEXT, updated REAL NOT NULL,
                CHECK ((table_id IS NULL) != (stream_id IS NULL))
            );
            CREATE TABLE IF NOT EXISTS dynamodb_stream_records (
                seq INTEGER PRIMARY KEY AUTOINCREMENT,
                stream INTEGER NOT NULL REFERENCES dynamodb_streams(id) ON DELETE CASCADE,
                document TEXT NOT NULL, created REAL NOT NULL, size INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS dynamodb_stream_records_read ON dynamodb_stream_records(stream,seq);
            CREATE INDEX IF NOT EXISTS dynamodb_stream_records_age ON dynamodb_stream_records(created);
            CREATE TABLE IF NOT EXISTS dynamodb_stream_tokens (
                token TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                stream INTEGER NOT NULL REFERENCES dynamodb_streams(id) ON DELETE CASCADE,
                position INTEGER NOT NULL, expires REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS dynamodb_transactions (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                token TEXT NOT NULL,
                fingerprint TEXT NOT NULL,
                response TEXT NOT NULL,
                expires REAL NOT NULL,
                PRIMARY KEY(account,region,token)
            );",
        )?;
        #[cfg(feature = "dynamodb")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS dynamodb_source_identities(stream INTEGER PRIMARY KEY REFERENCES dynamodb_streams(id) ON DELETE CASCADE,identity TEXT NOT NULL UNIQUE);")?;
        #[cfg(feature = "sqs")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sqs_iam_sources (
                account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,
                PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS queues (
                id INTEGER PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                attributes TEXT NOT NULL,
                tags TEXT NOT NULL,
                created INTEGER NOT NULL,
                modified INTEGER NOT NULL,
                UNIQUE(account, region, name)
            );
            CREATE INDEX IF NOT EXISTS sqs_queues_by_dead_letter ON queues(account,region,json_extract(NULLIF(json_extract(attributes,'$.RedrivePolicy'),''),'$.deadLetterTargetArn'),name);
            CREATE TABLE IF NOT EXISTS messages (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,
                id TEXT NOT NULL UNIQUE,
                queue INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
                body TEXT NOT NULL,
                encryption TEXT,
                attributes TEXT NOT NULL,
                sent INTEGER NOT NULL,
                available INTEGER NOT NULL,
                expires INTEGER NOT NULL,
                receipt TEXT,
                receives INTEGER NOT NULL DEFAULT 0,
                first_received INTEGER,
                group_id TEXT,
                dedup_id TEXT
            );
            CREATE INDEX IF NOT EXISTS messages_receive ON messages(queue, sequence, available, group_id, receipt);
            CREATE INDEX IF NOT EXISTS messages_expiry ON messages(queue, expires);
            DROP INDEX IF EXISTS messages_queue;
            CREATE TABLE IF NOT EXISTS sqs_lambda_settlements(id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,fingerprint TEXT NOT NULL,applied INTEGER NOT NULL,deleted_count INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS sqs_lambda_settlement_expiry ON sqs_lambda_settlements(applied);
            CREATE TABLE IF NOT EXISTS sqs_metric_clock(id INTEGER PRIMARY KEY CHECK(id=1),slot INTEGER NOT NULL);
            CREATE TABLE IF NOT EXISTS sqs_receive_attempts (
                queue INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
                token TEXT NOT NULL,
                messages TEXT NOT NULL,
                expires INTEGER NOT NULL,
                invalid INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(queue, token)
            );
            CREATE INDEX IF NOT EXISTS sqs_receive_attempts_expiry ON sqs_receive_attempts(expires);
            CREATE TABLE IF NOT EXISTS sqs_move_tasks (
                handle TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                source INTEGER REFERENCES queues(id) ON DELETE SET NULL,
                destination INTEGER REFERENCES queues(id) ON DELETE SET NULL,
                document TEXT NOT NULL, next INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS sqs_move_tasks_source ON sqs_move_tasks(source);
            CREATE TABLE IF NOT EXISTS sqs_keys (
                id TEXT PRIMARY KEY,
                queue INTEGER UNIQUE REFERENCES queues(id) ON DELETE SET NULL,
                material BLOB NOT NULL
            );
            CREATE TABLE IF NOT EXISTS deduplication (
                queue INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
                scope TEXT NOT NULL,
                group_id TEXT NOT NULL,
                token TEXT NOT NULL,
                message TEXT NOT NULL,
                sequence TEXT NOT NULL,
                expires INTEGER NOT NULL,
                PRIMARY KEY(queue, scope, group_id, token)
            );",
        )?;
        #[cfg(feature = "sqs")]
        {
            #[cfg(any(feature = "kms", feature = "discovery"))]
            crate::sqs::data_keys::init(&connection)?;
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('sqs_lambda_settlements') WHERE name='deleted_count')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE sqs_lambda_settlements ADD COLUMN deleted_count INTEGER NOT NULL DEFAULT 0",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('queues') WHERE name='identity')",[],|r|r.get::<_,bool>(0))? {
                connection.execute_batch("BEGIN;
                    ALTER TABLE queues ADD COLUMN identity TEXT NOT NULL DEFAULT '';
                    UPDATE queues SET identity=lower(hex(randomblob(16)));
                    COMMIT;")?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('queues') WHERE name='kms_remote')",[],|r|r.get::<_,bool>(0))? {
                connection.execute_batch("BEGIN;
                    ALTER TABLE queues ADD COLUMN kms_remote INTEGER;
                    UPDATE queues SET kms_remote=0 WHERE COALESCE(json_extract(attributes,'$.KmsMasterKeyId'),'')<>'';
                    COMMIT;")?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('queues') WHERE name='last_active')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE queues ADD COLUMN last_active INTEGER",[])?;
                connection.execute("UPDATE queues SET last_active=MAX(created,modified)*1000",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='age_started')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE messages ADD COLUMN age_started INTEGER",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='queue_receives')",[],|r|r.get::<_,bool>(0))? {
                connection.execute_batch("BEGIN;
                    ALTER TABLE messages ADD COLUMN queue_receives INTEGER NOT NULL DEFAULT 0;
                    UPDATE messages SET queue_receives=receives;
                    COMMIT;")?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='visibility_changed')",[],|r|r.get::<_,bool>(0))? {
                // Old in-flight receipts have no ownership evidence. Preserve their deadlines
                // until an ordinary receive establishes a new lease.
                connection.execute("ALTER TABLE messages ADD COLUMN visibility_changed INTEGER NOT NULL DEFAULT 1",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='dead_letter_source')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE messages ADD COLUMN dead_letter_source TEXT",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='trace_header')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE messages ADD COLUMN trace_header TEXT",[])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='sender')",[],|r|r.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE messages ADD COLUMN sender TEXT",[])?;
            }
            let has_encryption: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('messages') WHERE name='encryption')",
                [], |row| row.get(0),
            )?;
            if !has_encryption {
                connection.execute("ALTER TABLE messages ADD COLUMN encryption TEXT", [])?;
            }
            connection.execute("CREATE INDEX IF NOT EXISTS messages_data_key ON messages(json_extract(encryption,'$.DataKey.Id')) WHERE encryption IS NOT NULL",[])?;
            let has_scope: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_table_info('deduplication') WHERE name='scope')",
                [], |row| row.get(0),
            )?;
            if !has_scope {
                // Recover separate IDs from retained messages. Entries whose messages were
                // already deleted keep their old key until a retry resolves it or it expires.
                connection.execute_batch(
                    "BEGIN IMMEDIATE;
                    CREATE TABLE deduplication_new (
                        queue INTEGER NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
                        scope TEXT NOT NULL,
                        group_id TEXT NOT NULL,
                        token TEXT NOT NULL,
                        message TEXT NOT NULL,
                        sequence TEXT NOT NULL,
                        expires INTEGER NOT NULL,
                        PRIMARY KEY(queue,scope,group_id,token)
                    );
                    INSERT INTO deduplication_new(queue,scope,group_id,token,message,sequence,expires)
                    SELECT d.queue,
                        CASE WHEN d.token=m.dedup_id THEN 'queue'
                             WHEN d.token=m.group_id||':'||m.dedup_id THEN 'messageGroup'
                             ELSE 'legacy' END,
                        CASE WHEN d.token=m.group_id||':'||m.dedup_id THEN m.group_id ELSE '' END,
                        CASE WHEN d.token=m.dedup_id OR d.token=m.group_id||':'||m.dedup_id THEN m.dedup_id ELSE d.token END,
                        d.message,d.sequence,d.expires
                    FROM deduplication d LEFT JOIN messages m ON m.id=d.message;
                    DROP TABLE deduplication;
                    ALTER TABLE deduplication_new RENAME TO deduplication;
                    COMMIT;",
                )?;
            }
        }
        #[cfg(feature = "msk")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS msk_clusters (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                arn TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                info TEXT NOT NULL,
                brokers TEXT NOT NULL,
                UNIQUE(account, region, name)
            );
            CREATE TABLE IF NOT EXISTS msk_networks (
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS msk_roles (
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                role_id TEXT, role_arn TEXT
            );
            CREATE TABLE IF NOT EXISTS msk_cluster_policies (
                cluster_arn TEXT PRIMARY KEY REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                version TEXT NOT NULL,
                policy TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS msk_log_sources (
                cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                broker INTEGER NOT NULL,
                kind TEXT NOT NULL,
                destination TEXT NOT NULL,
                file_identity TEXT NOT NULL,
                offset INTEGER NOT NULL,
                PRIMARY KEY(cluster_arn, broker, kind)
            );
            CREATE TABLE IF NOT EXISTS msk_log_bindings (
                cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                kind TEXT NOT NULL, PRIMARY KEY(cluster_arn,kind)
            );
            CREATE TABLE IF NOT EXISTS msk_log_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cluster_arn TEXT NOT NULL,broker INTEGER NOT NULL,kind TEXT NOT NULL,
                account TEXT NOT NULL,region TEXT NOT NULL,destination TEXT NOT NULL,
                object_key TEXT NOT NULL,data BLOB NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,available INTEGER NOT NULL DEFAULT 0,last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS msk_log_delivery_source ON msk_log_deliveries(cluster_arn,broker,kind,destination,id);
            CREATE TABLE IF NOT EXISTS msk_scram (
                cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                secret_arn TEXT NOT NULL,
                info TEXT NOT NULL,
                PRIMARY KEY(cluster_arn,secret_arn)
            );
            CREATE TABLE IF NOT EXISTS msk_operations (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                arn TEXT PRIMARY KEY,
                cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                info TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS msk_configurations (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                arn TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                info TEXT NOT NULL,
                tags TEXT NOT NULL DEFAULT '{}',
                UNIQUE(account, region, name)
            );
            CREATE TABLE IF NOT EXISTS msk_configuration_revisions (
                arn TEXT NOT NULL REFERENCES msk_configurations(arn) ON DELETE CASCADE,
                revision INTEGER NOT NULL,
                info TEXT NOT NULL,
                PRIMARY KEY(arn, revision)
            );",
        )?;
        #[cfg(feature = "msk")]
        if !connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('msk_log_sources') WHERE name='kind')",
            [],
            |row| row.get::<_, bool>(0),
        )? {
            connection.execute_batch("BEGIN IMMEDIATE;
                CREATE TABLE msk_log_sources_new (
                    cluster_arn TEXT NOT NULL REFERENCES msk_clusters(arn) ON DELETE CASCADE,
                    broker INTEGER NOT NULL,kind TEXT NOT NULL,destination TEXT NOT NULL,
                    file_identity TEXT NOT NULL,offset INTEGER NOT NULL,
                    PRIMARY KEY(cluster_arn,broker,kind));
                INSERT INTO msk_log_sources_new SELECT cluster_arn,broker,'cloudWatchLogs',log_group,file_identity,offset FROM msk_log_sources;
                DROP TABLE msk_log_sources;
                ALTER TABLE msk_log_sources_new RENAME TO msk_log_sources;
                COMMIT;")?;
        }
        #[cfg(feature = "ec2")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS ec2_resources (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                kind TEXT NOT NULL,
                id TEXT NOT NULL,
                document TEXT NOT NULL,
                attributes TEXT NOT NULL DEFAULT '{}',
                PRIMARY KEY(account, region, kind, id)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS ec2_transit_gateway_vpc ON ec2_resources(
                account,region,json_extract(document,'$.transitGatewayId'),json_extract(document,'$.vpcId'))
                WHERE kind='transit-gateway-attachment';
            CREATE TABLE IF NOT EXISTS ec2_capacity_transfers(account TEXT NOT NULL,region TEXT NOT NULL,action TEXT NOT NULL,token TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,PRIMARY KEY(account,region,action,token));
            CREATE TABLE IF NOT EXISTS ec2_profile_credentials(token TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,instance TEXT NOT NULL,source TEXT NOT NULL,request TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS ec2_elbv2_networks(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS ec2_cache_networks(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS ec2_rds_networks(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS ec2_gateway_networks(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner));
            CREATE TABLE IF NOT EXISTS ec2_ecs_networks(account TEXT NOT NULL,region TEXT NOT NULL,task TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,task));
            CREATE TABLE IF NOT EXISTS ec2_eks_compute(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner));
            CREATE TABLE IF NOT EXISTS ec2_eks_workers(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,node TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner,node));
            CREATE TABLE IF NOT EXISTS ec2_eks_networks(account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,request TEXT NOT NULL,response TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,owner));
            CREATE TABLE IF NOT EXISTS ec2_msk_networks (
                account TEXT NOT NULL, region TEXT NOT NULL, owner TEXT NOT NULL,
                request TEXT NOT NULL, response TEXT NOT NULL, released INTEGER NOT NULL,
                PRIMARY KEY(account,region,owner)
            );
            CREATE TABLE IF NOT EXISTS ec2_interface_requests (
                account TEXT NOT NULL, region TEXT NOT NULL, token TEXT NOT NULL,
                request TEXT NOT NULL, response TEXT NOT NULL,
                PRIMARY KEY(account,region,token)
            );
            CREATE INDEX IF NOT EXISTS ec2_rules_by_group ON ec2_resources(account,region,json_extract(document,'$.groupId'),id) WHERE kind='security-group-rule';
            CREATE INDEX IF NOT EXISTS ec2_keys_by_name ON ec2_resources(account,region,json_extract(document,'$.keyName'),id) WHERE kind='key-pair';",
        )?;
        #[cfg(feature = "kms")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS kms_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS kms_keys (
                id TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                metadata TEXT NOT NULL,
                material BLOB NOT NULL,
                policy TEXT NOT NULL,
                tags TEXT NOT NULL,
                rotation TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS kms_keys_by_scope ON kms_keys(account,region,id);
            CREATE INDEX IF NOT EXISTS kms_keys_ciphertext ON kms_keys(region,json_extract(metadata,'$.KeyId'));
            CREATE INDEX IF NOT EXISTS kms_keys_multi_region ON kms_keys(account,json_extract(metadata,'$.KeyId'),region) WHERE json_extract(metadata,'$.MultiRegion')=1;
            CREATE INDEX IF NOT EXISTS kms_keys_waiting_replicas ON kms_keys(id) WHERE json_extract(metadata,'$.KeyState')='PendingReplicaDeletion';
            CREATE INDEX IF NOT EXISTS kms_keys_expiring ON kms_keys(json_extract(metadata,'$.DeletionDate')) WHERE json_extract(metadata,'$.KeyState')='PendingDeletion';
            CREATE TABLE IF NOT EXISTS kms_key_materials (
                key_id TEXT NOT NULL REFERENCES kms_keys(id) ON DELETE CASCADE,
                sequence INTEGER NOT NULL,
                material_id TEXT NOT NULL,
                material BLOB NOT NULL,
                rotated REAL,
                rotation_type TEXT,
                PRIMARY KEY(key_id,sequence),
                UNIQUE(key_id,material_id)
            );
            CREATE TABLE IF NOT EXISTS kms_imported_material (
                key_id TEXT PRIMARY KEY REFERENCES kms_keys(id) ON DELETE CASCADE,
                material_id TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS kms_import_tokens (
                token BLOB PRIMARY KEY,
                key_id TEXT NOT NULL REFERENCES kms_keys(id) ON DELETE CASCADE,
                private_key BLOB NOT NULL,
                algorithm TEXT NOT NULL,
                expires REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS kms_import_tokens_by_key ON kms_import_tokens(key_id);
            CREATE TABLE IF NOT EXISTS kms_aliases (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                key_id TEXT NOT NULL REFERENCES kms_keys(id) ON DELETE CASCADE,
                created REAL NOT NULL,
                modified REAL NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS kms_aliases_by_key ON kms_aliases(account,region,key_id,name);
            CREATE TABLE IF NOT EXISTS kms_grants (
                id TEXT PRIMARY KEY,
                key_id TEXT NOT NULL REFERENCES kms_keys(id) ON DELETE CASCADE,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                document TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS kms_grants_by_key ON kms_grants(key_id,account,region,id);
            CREATE INDEX IF NOT EXISTS kms_grants_by_grantee ON kms_grants(account,region,key_id,json_extract(document,'$.GranteePrincipal'),id);
            CREATE INDEX IF NOT EXISTS kms_grants_by_retiring ON kms_grants(account,region,json_extract(document,'$.RetiringPrincipal'),id);
            CREATE INDEX IF NOT EXISTS kms_grants_by_retiring_service ON kms_grants(account,region,json_extract(document,'$.RetiringServicePrincipal'),id);
            CREATE TABLE IF NOT EXISTS kms_grant_tokens (
                token TEXT PRIMARY KEY,
                grant_id TEXT NOT NULL REFERENCES kms_grants(id) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS kms_grant_tokens_by_grant ON kms_grant_tokens(grant_id);",
        )?;
        #[cfg(feature = "cognito")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS cognito_resources (
            account TEXT NOT NULL,region TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,
            pool_id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,kind,id)
        ); CREATE INDEX IF NOT EXISTS cognito_pool_resources ON cognito_resources(account,region,pool_id);")?;
        #[cfg(feature = "cognito")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cognito_resources') WHERE name='internal')",[],|r|r.get::<_,bool>(0))? {
                connection.execute_batch("ALTER TABLE cognito_resources ADD COLUMN internal TEXT NOT NULL DEFAULT '{}';")?;
            }
            connection.execute_batch("CREATE UNIQUE INDEX IF NOT EXISTS cognito_public_ids ON cognito_resources(kind,id) WHERE kind IN ('pool','client');
                CREATE TABLE IF NOT EXISTS cognito_sessions(token TEXT PRIMARY KEY,kind TEXT NOT NULL,pool_id TEXT NOT NULL,client_id TEXT NOT NULL,user_id TEXT NOT NULL,expires REAL NOT NULL,document TEXT NOT NULL);
                CREATE INDEX IF NOT EXISTS cognito_sessions_user ON cognito_sessions(user_id);
                CREATE INDEX IF NOT EXISTS cognito_sessions_expiry ON cognito_sessions(expires);
                CREATE TABLE IF NOT EXISTS cognito_issuers(issuer TEXT PRIMARY KEY,pool_id TEXT NOT NULL,jwks TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS cognito_group_users(pool_id TEXT NOT NULL,group_name TEXT NOT NULL,user_id TEXT NOT NULL,PRIMARY KEY(pool_id,group_name,user_id));
                CREATE INDEX IF NOT EXISTS cognito_group_users_user ON cognito_group_users(user_id);
                CREATE TABLE IF NOT EXISTS cognito_email_backends(pool_id TEXT PRIMARY KEY,remote INTEGER NOT NULL);
                CREATE TABLE IF NOT EXISTS cognito_email_outbox(id INTEGER PRIMARY KEY AUTOINCREMENT,delivery_id TEXT NOT NULL UNIQUE,account TEXT NOT NULL,region TEXT NOT NULL,pool_id TEXT NOT NULL,user_id TEXT NOT NULL,purpose TEXT NOT NULL,guard TEXT NOT NULL,document TEXT NOT NULL,attempts INTEGER NOT NULL DEFAULT 0,next_attempt REAL NOT NULL DEFAULT 0);")?;
        }
        #[cfg(feature = "secretsmanager")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS secretsmanager_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));")?;
        #[cfg(feature = "secretsmanager")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS secrets (
                arn TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                UNIQUE(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS secrets_deletion_date
                ON secrets(json_extract(document,'$.DeletedDate'))
                WHERE json_extract(document,'$.DeletedDate') IS NOT NULL;
            CREATE TABLE IF NOT EXISTS secret_webhook_owners(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,request TEXT NOT NULL,arn TEXT NOT NULL,auth TEXT NOT NULL,remote_kms INTEGER NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(account,region,token));
            CREATE INDEX IF NOT EXISTS secret_webhook_arn ON secret_webhook_owners(account,region,arn);
            CREATE TABLE IF NOT EXISTS secret_webhook_changes(account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,operation TEXT NOT NULL,request TEXT NOT NULL,result TEXT NOT NULL,PRIMARY KEY(account,region,token,operation));
            CREATE TABLE IF NOT EXISTS secret_rds_owners(account TEXT NOT NULL, region TEXT NOT NULL, token TEXT NOT NULL, request TEXT NOT NULL, arn TEXT NOT NULL, remote_kms INTEGER NOT NULL, released INTEGER NOT NULL, PRIMARY KEY(account,region,token));
            CREATE TABLE IF NOT EXISTS secret_versions (
                arn TEXT NOT NULL REFERENCES secrets(arn) ON DELETE CASCADE,
                id TEXT NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(arn,id)
            );
            CREATE TABLE IF NOT EXISTS secret_replication_jobs (
                arn TEXT NOT NULL REFERENCES secrets(arn) ON DELETE CASCADE,
                region TEXT NOT NULL,
                generation TEXT NOT NULL,
                overwrite INTEGER NOT NULL,
                available REAL NOT NULL,
                PRIMARY KEY(arn,region)
            );
            CREATE INDEX IF NOT EXISTS secret_versions_labeled
                ON secret_versions(arn,id,json_extract(document,'$.VersionStages'))
                WHERE json_array_length(document,'$.VersionStages')>0;",
        )?;
        #[cfg(feature = "sns")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS sns_iam_sources (account TEXT NOT NULL, partition TEXT NOT NULL, identity_id TEXT NOT NULL, source TEXT NOT NULL, PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS sns_topics (
                arn TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS sns_sms_opt_outs (
                partition TEXT, account TEXT, region TEXT, phone TEXT,
                opted_out INTEGER NOT NULL DEFAULT 1, last_opt_in INTEGER,
                PRIMARY KEY(partition,account,region,phone)
            );
            CREATE TABLE IF NOT EXISTS sns_sms_origination_numbers (
                partition TEXT, account TEXT, region TEXT, phone TEXT, document TEXT NOT NULL,
                PRIMARY KEY(partition,account,region,phone)
            );
            CREATE TABLE IF NOT EXISTS sns_sms_attributes (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(partition,account,region)
            );
            CREATE TABLE IF NOT EXISTS sns_sms_sandbox_numbers (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL,
                phone TEXT NOT NULL, status TEXT NOT NULL, created INTEGER NOT NULL,
                otp_created INTEGER NOT NULL, PRIMARY KEY(partition,account,region,phone)
            );
            CREATE TABLE IF NOT EXISTS sns_platform_applications (
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL,
                name TEXT NOT NULL, platform TEXT NOT NULL, attributes TEXT NOT NULL,
                UNIQUE(account,region,platform,name)
            );
            CREATE TABLE IF NOT EXISTS sns_platform_endpoints (
                arn TEXT PRIMARY KEY, application TEXT NOT NULL REFERENCES sns_platform_applications(arn) ON DELETE CASCADE,
                token TEXT NOT NULL, attributes TEXT NOT NULL, UNIQUE(application,token)
            );
            CREATE INDEX IF NOT EXISTS sns_platform_endpoint_order ON sns_platform_endpoints(application,arn);
            CREATE TABLE IF NOT EXISTS sns_platform_messages (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                endpoint TEXT NOT NULL, message_id TEXT NOT NULL, document TEXT NOT NULL,
                created INTEGER NOT NULL, UNIQUE(endpoint,message_id)
            );
            CREATE INDEX IF NOT EXISTS sns_platform_message_order ON sns_platform_messages(endpoint,id);
            CREATE TABLE IF NOT EXISTS sns_signing_key (
                id INTEGER PRIMARY KEY CHECK(id=1),
                private_key BLOB NOT NULL,
                certificate TEXT NOT NULL,
                fingerprint TEXT NOT NULL UNIQUE
            );
            CREATE TABLE IF NOT EXISTS sns_subscriptions (
                arn TEXT PRIMARY KEY,
                topic TEXT NOT NULL REFERENCES sns_topics(arn) ON DELETE CASCADE,
                document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS sns_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                subscription TEXT NOT NULL REFERENCES sns_subscriptions(arn) ON DELETE CASCADE,
                endpoint TEXT NOT NULL,
                group_id TEXT,
                document TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                available INTEGER NOT NULL,
                last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS sns_delivery_order ON sns_deliveries(subscription,group_id,id);
            CREATE TABLE IF NOT EXISTS sns_http_confirmations (
                subscription TEXT PRIMARY KEY, topic TEXT NOT NULL REFERENCES sns_topics(arn) ON DELETE CASCADE,
                token TEXT NOT NULL UNIQUE, expires INTEGER NOT NULL, snapshot TEXT NOT NULL, authenticated INTEGER NOT NULL, next_delivery INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sns_http_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                subscription TEXT NOT NULL REFERENCES sns_http_confirmations(subscription) ON DELETE CASCADE,
                document TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, available INTEGER NOT NULL,
                terminal INTEGER NOT NULL DEFAULT 0, lease TEXT, last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS sns_deduplication (
                topic TEXT NOT NULL REFERENCES sns_topics(arn) ON DELETE CASCADE,
                token TEXT NOT NULL,
                document TEXT NOT NULL,
                expires INTEGER NOT NULL,
                PRIMARY KEY(topic,token)
            );",
        )?;
        #[cfg(feature = "ssm")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS ssm_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS ssm_ops_item_events(seq INTEGER PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,item TEXT NOT NULL,document TEXT NOT NULL);
            CREATE INDEX IF NOT EXISTS ssm_ops_events_scope ON ssm_ops_item_events(account,region,seq);
            CREATE INDEX IF NOT EXISTS ssm_ops_events_item ON ssm_ops_item_events(account,region,item,seq);
            CREATE TABLE IF NOT EXISTS ssm_ops_items(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS ssm_ops_metadata(account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,arn));
            CREATE TABLE IF NOT EXISTS ssm_maintenance_windows(
                account TEXT NOT NULL, region TEXT NOT NULL, window_id TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,window_id)
            );
            CREATE INDEX IF NOT EXISTS ssm_window_due ON ssm_maintenance_windows(
                CASE WHEN json_type(document,'$._Due') IS NULL THEN 0 ELSE json_extract(document,'$._Due') END) WHERE json_extract(document,'$.Enabled')=1;
            CREATE TABLE IF NOT EXISTS ssm_execution_previews(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE TABLE IF NOT EXISTS ssm_compliance(account TEXT NOT NULL,region TEXT NOT NULL,resource TEXT NOT NULL,kind TEXT NOT NULL,association TEXT NOT NULL,automatic INTEGER NOT NULL,hash TEXT,document TEXT NOT NULL,PRIMARY KEY(account,region,resource,kind,association));
            CREATE INDEX IF NOT EXISTS ssm_compliance_association ON ssm_compliance(account,region,association) WHERE association<>'';
            CREATE TABLE IF NOT EXISTS ssm_associations(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,version INTEGER NOT NULL,document TEXT NOT NULL,due REAL,PRIMARY KEY(account,region,id,version));
            CREATE INDEX IF NOT EXISTS ssm_associations_due ON ssm_associations(due) WHERE due IS NOT NULL;
            CREATE TABLE IF NOT EXISTS ssm_association_runs(account TEXT NOT NULL,region TEXT NOT NULL,association TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,association,id));
            CREATE TABLE IF NOT EXISTS ssm_automations(account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region,id));
            CREATE INDEX IF NOT EXISTS ssm_automation_due ON ssm_automations(json_extract(document,'$._Due'));
            CREATE UNIQUE INDEX IF NOT EXISTS ssm_automation_token ON ssm_automations(account,region,json_extract(document,'$._Request.ClientToken'));
            CREATE TABLE IF NOT EXISTS ssm_window_executions(
                account TEXT NOT NULL, region TEXT NOT NULL, window_id TEXT NOT NULL,
                execution_id TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,execution_id)
            );
            CREATE INDEX IF NOT EXISTS ssm_window_history ON ssm_window_executions(account,region,window_id);
            CREATE INDEX IF NOT EXISTS ssm_window_active ON ssm_window_executions(json_extract(document,'$.Status'))
                WHERE json_extract(document,'$.Status') IN ('IN_PROGRESS','CANCELLING');
            CREATE TABLE IF NOT EXISTS ssm_maintenance_window_tokens(
                account TEXT NOT NULL, region TEXT NOT NULL, action TEXT NOT NULL, token TEXT NOT NULL,
                request TEXT NOT NULL, response TEXT NOT NULL, PRIMARY KEY(account,region,action,token)
            );
            CREATE TABLE IF NOT EXISTS ssm_syncs(
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,name,kind)
            );
            CREATE TABLE IF NOT EXISTS ssm_compliance_pending(
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL,
                resource TEXT NOT NULL, dirty INTEGER NOT NULL,
                PRIMARY KEY(account,region,name,resource),
                FOREIGN KEY(account,region,name,kind) REFERENCES ssm_syncs ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS ssm_compliance_dirty ON ssm_compliance_pending(account,region) WHERE dirty=1;
            CREATE TRIGGER IF NOT EXISTS ssm_compliance_insert AFTER INSERT ON ssm_compliance BEGIN
                INSERT INTO ssm_compliance_pending SELECT account,region,name,kind,NEW.resource,1
                FROM ssm_syncs WHERE account=NEW.account AND region=NEW.region AND kind='SyncToDestination'
                ON CONFLICT(account,region,name,resource) DO UPDATE SET dirty=1;
            END;
            CREATE TRIGGER IF NOT EXISTS ssm_compliance_update AFTER UPDATE ON ssm_compliance BEGIN
                INSERT INTO ssm_compliance_pending SELECT account,region,name,kind,NEW.resource,1
                FROM ssm_syncs WHERE account=NEW.account AND region=NEW.region AND kind='SyncToDestination'
                ON CONFLICT(account,region,name,resource) DO UPDATE SET dirty=1;
            END;
            CREATE TRIGGER IF NOT EXISTS ssm_compliance_delete AFTER DELETE ON ssm_compliance BEGIN
                INSERT INTO ssm_compliance_pending SELECT account,region,name,kind,OLD.resource,1
                FROM ssm_syncs WHERE account=OLD.account AND region=OLD.region AND kind='SyncToDestination'
                ON CONFLICT(account,region,name,resource) DO UPDATE SET dirty=1;
            END;
            CREATE TABLE IF NOT EXISTS ssm_inventory(
                account TEXT NOT NULL, region TEXT NOT NULL, instance TEXT NOT NULL, kind TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,instance,kind)
            );
            CREATE INDEX IF NOT EXISTS ssm_inventory_type ON ssm_inventory(account,region,kind,instance);
            CREATE TABLE IF NOT EXISTS ssm_inventory_schemas(
                account TEXT NOT NULL, region TEXT NOT NULL, kind TEXT NOT NULL, version TEXT NOT NULL,
                attributes TEXT NOT NULL, disabled INTEGER NOT NULL, PRIMARY KEY(account,region,kind,version)
            );
            CREATE TABLE IF NOT EXISTS ssm_inventory_deletions(
                account TEXT NOT NULL, region TEXT NOT NULL, id TEXT NOT NULL, token TEXT, request TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,id), UNIQUE(account,region,token)
            );
            CREATE TABLE IF NOT EXISTS ssm_documents(
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS ssm_parameters (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS ssm_settings(
                account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region,id)
            );
            CREATE INDEX IF NOT EXISTS ssm_parameter_tiers ON ssm_parameters(account,region,json_extract(document,'$.Tier'));
            CREATE TABLE IF NOT EXISTS ssm_event_owners (
                account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS ssm_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,available REAL NOT NULL DEFAULT 0,last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS ssm_event_order ON ssm_events(account,region,json_extract(document,'$.detail.name'),id);
            CREATE TABLE IF NOT EXISTS ssm_versions (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                version INTEGER NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(account,region,name,version),
                FOREIGN KEY(account,region,name) REFERENCES ssm_parameters(account,region,name) ON DELETE CASCADE
            );",
        )?;
        #[cfg(feature = "discovery")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS discovered_credentials(id TEXT PRIMARY KEY);")?;
        #[cfg(feature = "sts")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS sts_remote_roles(arn TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS sts_iam_sources(
                account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,
                PRIMARY KEY(account,partition,identity_id)
            );
            CREATE TABLE IF NOT EXISTS sts_issuer_sources(issuer TEXT PRIMARY KEY,service TEXT NOT NULL);
            CREATE TABLE IF NOT EXISTS sts_ec2_credentials(
                token TEXT PRIMARY KEY,instance TEXT NOT NULL,request TEXT,key TEXT,released INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sts_lambda_credentials(
                token TEXT PRIMARY KEY,function TEXT NOT NULL,request TEXT,key TEXT,released INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS sts_ecs_credentials(
                task TEXT PRIMARY KEY,role TEXT,role_id TEXT,key TEXT,released INTEGER NOT NULL DEFAULT 0
            );")?;
        #[cfg(any(feature = "iam", feature = "sts"))]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS local_credentials (
                id TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                document TEXT NOT NULL
            );",
        )?;
        #[cfg(feature = "iam")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS iam_resources (
                account TEXT NOT NULL,
                partition TEXT NOT NULL,
                kind TEXT NOT NULL,
                name TEXT NOT NULL COLLATE NOCASE,
                document TEXT NOT NULL,
                PRIMARY KEY(account,partition,kind,name)
            );
            CREATE TABLE IF NOT EXISTS iam_application_scaling_roles(partition TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,owner TEXT NOT NULL,namespace TEXT NOT NULL,role_id TEXT NOT NULL,role_arn TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(partition,account,region,owner));
            CREATE TABLE IF NOT EXISTS iam_autoscaling_roles(partition TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,role_id TEXT NOT NULL,role_arn TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(partition,account,region,token));
            CREATE TABLE IF NOT EXISTS iam_ecs_roles(partition TEXT NOT NULL,account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,owner TEXT NOT NULL,role_id TEXT NOT NULL,role_arn TEXT NOT NULL,released INTEGER NOT NULL,PRIMARY KEY(partition,account,region,token));
            CREATE TABLE IF NOT EXISTS iam_elbv2_roles(partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, owner TEXT NOT NULL, role_id TEXT NOT NULL, role_arn TEXT NOT NULL, released INTEGER NOT NULL, PRIMARY KEY(partition,account,region,owner));
            CREATE TABLE IF NOT EXISTS iam_msk_roles(partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, owner TEXT NOT NULL, role_id TEXT NOT NULL, role_arn TEXT NOT NULL, released INTEGER NOT NULL, PRIMARY KEY(partition,account,region,owner));
            CREATE TABLE IF NOT EXISTS iam_cache_roles(partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, token TEXT NOT NULL, owner TEXT NOT NULL, role_id TEXT NOT NULL, role_arn TEXT NOT NULL, released INTEGER NOT NULL, PRIMARY KEY(partition,account,region,token));
            CREATE TABLE IF NOT EXISTS iam_rds_roles(partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, token TEXT NOT NULL, owner TEXT NOT NULL, role_id TEXT NOT NULL, role_arn TEXT NOT NULL, released INTEGER NOT NULL, PRIMARY KEY(partition,account,region,token));
            CREATE TABLE IF NOT EXISTS iam_listener_certificates (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL, token TEXT NOT NULL,
                owner TEXT NOT NULL, request TEXT NOT NULL, identities TEXT NOT NULL, released INTEGER NOT NULL,
                PRIMARY KEY(partition,account,region,token)
            );
            CREATE TABLE IF NOT EXISTS iam_eks_node_roles (
                partition TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL,
                owner TEXT NOT NULL, arn TEXT, role_id TEXT, released INTEGER NOT NULL,
                PRIMARY KEY(partition,account,region,owner)
            );
            CREATE TABLE IF NOT EXISTS iam_oidc_providers (
                arn TEXT PRIMARY KEY,
                account TEXT NOT NULL,
                partition TEXT NOT NULL,
                document TEXT NOT NULL
            );",
        )?;
        #[cfg(feature = "scheduler")]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS scheduler_groups (
            account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL, tags TEXT NOT NULL,
            PRIMARY KEY(account,region,name)
        );
        CREATE TABLE IF NOT EXISTS scheduler_schedules (
            arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, group_name TEXT NOT NULL, name TEXT NOT NULL,
            document TEXT NOT NULL, due REAL, completed INTEGER NOT NULL DEFAULT 0,
            UNIQUE(account,region,group_name,name),
            FOREIGN KEY(account,region,group_name) REFERENCES scheduler_groups(account,region,name) ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS scheduler_schedules_due ON scheduler_schedules(due);
        CREATE TABLE IF NOT EXISTS scheduler_deliveries (
            id TEXT PRIMARY KEY, schedule TEXT NOT NULL REFERENCES scheduler_schedules(arn) ON DELETE CASCADE,
            document TEXT NOT NULL, scheduled REAL NOT NULL, created REAL NOT NULL, available REAL NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, terminal TEXT, last_error TEXT
        );
        CREATE INDEX IF NOT EXISTS scheduler_deliveries_due ON scheduler_deliveries(available);
        CREATE TABLE IF NOT EXISTS scheduler_invocation_usage (
            account TEXT NOT NULL, region TEXT NOT NULL, second INTEGER NOT NULL, used INTEGER NOT NULL,
            PRIMARY KEY(account,region)
        );
        CREATE TABLE IF NOT EXISTS scheduler_tokens (
            account TEXT NOT NULL, region TEXT NOT NULL, action TEXT NOT NULL, token TEXT NOT NULL,
            request TEXT NOT NULL, response TEXT NOT NULL, expires REAL NOT NULL,
            PRIMARY KEY(account,region,action,token)
        );")?;
        #[cfg(feature = "scheduler")]
        {
            // Existing schedules retain their original local service ownership.
            for table in ["scheduler_schedules", "scheduler_deliveries"] {
                for column in ["target_source", "dead_letter_source"] {
                    if !connection.query_row(&format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name=?1)"), [column], |r| r.get::<_,bool>(0))? {
                        connection.execute(&format!("ALTER TABLE {table} ADD COLUMN {column} TEXT NOT NULL DEFAULT 'local'"), [])?;
                    }
                }
            }
            connection.execute_batch("CREATE TABLE IF NOT EXISTS scheduler_remote_requests (
                delivery TEXT PRIMARY KEY REFERENCES scheduler_deliveries(id) ON DELETE CASCADE,
                execution TEXT NOT NULL, request TEXT NOT NULL
            );")?;
        }
        #[cfg(all(feature = "eventbridge", feature = "logs"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS eventbridge_log_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                destination TEXT NOT NULL, record TEXT NOT NULL
            );")?;
        #[cfg(feature = "eventbridge")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS eventbridge_xray_receipts(
                account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,expires REAL NOT NULL,
                PRIMARY KEY(account,region,id)
            );
            CREATE INDEX IF NOT EXISTS eventbridge_xray_expiry ON eventbridge_xray_receipts(expires);
            CREATE TABLE IF NOT EXISTS eventbridge_buses (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS eventbridge_endpoints (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, id TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,name), UNIQUE(account,id)
            );
            CREATE TABLE IF NOT EXISTS eventbridge_partner_sources (
                region TEXT NOT NULL, name TEXT NOT NULL, owner TEXT NOT NULL,
                account TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(region,name)
            );
            CREATE INDEX IF NOT EXISTS eventbridge_partner_source_customer ON eventbridge_partner_sources(account,region,name);
            CREATE INDEX IF NOT EXISTS eventbridge_partner_source_owner ON eventbridge_partner_sources(owner,region,name);
            CREATE INDEX IF NOT EXISTS eventbridge_partner_source_expiry
                ON eventbridge_partner_sources(region,json_extract(document,'$.ExpirationTime'))
                WHERE json_extract(document,'$.State')='PENDING';
            CREATE TABLE IF NOT EXISTS eventbridge_rules (
                account TEXT NOT NULL, region TEXT NOT NULL, bus TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(account,region,bus,name),
                FOREIGN KEY(account,region,bus) REFERENCES eventbridge_buses(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS eventbridge_connections (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS eventbridge_api_destinations (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL,
                window INTEGER NOT NULL DEFAULT 0, calls INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(account,region,name));
            CREATE TABLE IF NOT EXISTS eventbridge_targets (
                account TEXT NOT NULL, region TEXT NOT NULL, bus TEXT NOT NULL, rule TEXT NOT NULL, id TEXT NOT NULL,
                document TEXT NOT NULL,
                PRIMARY KEY(account,region,bus,rule,id),
                FOREIGN KEY(account,region,bus,rule) REFERENCES eventbridge_rules(account,region,bus,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS eventbridge_v2_rules (
                account TEXT NOT NULL,region TEXT NOT NULL,source TEXT NOT NULL,name TEXT NOT NULL,
                revision INTEGER NOT NULL,receipt TEXT NOT NULL,owner TEXT NOT NULL,
                PRIMARY KEY(account,region,source), UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS eventbridge_schedules (
                account TEXT NOT NULL, region TEXT NOT NULL, bus TEXT NOT NULL, rule TEXT NOT NULL,
                due REAL,
                PRIMARY KEY(account,region,bus,rule),
                FOREIGN KEY(account,region,bus,rule) REFERENCES eventbridge_rules(account,region,bus,name) ON DELETE CASCADE
            );
            CREATE INDEX IF NOT EXISTS eventbridge_schedules_due ON eventbridge_schedules(due);
            CREATE TABLE IF NOT EXISTS eventbridge_deliveries (
                id INTEGER PRIMARY KEY AUTOINCREMENT, account TEXT NOT NULL, region TEXT NOT NULL,
                rule TEXT NOT NULL, target TEXT NOT NULL, event TEXT NOT NULL,
                created REAL NOT NULL, available REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT, terminal_error TEXT
            );
            CREATE INDEX IF NOT EXISTS eventbridge_deliveries_due ON eventbridge_deliveries(available,id);
            CREATE TABLE IF NOT EXISTS eventbridge_archives (
                id INTEGER PRIMARY KEY AUTOINCREMENT,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,bus TEXT NOT NULL,document TEXT NOT NULL,
                UNIQUE(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS eventbridge_archives_bus ON eventbridge_archives(account,region,bus);
            CREATE TABLE IF NOT EXISTS eventbridge_archived_events (
                sequence INTEGER PRIMARY KEY AUTOINCREMENT,archive INTEGER NOT NULL REFERENCES eventbridge_archives(id) ON DELETE CASCADE,
                event_id TEXT NOT NULL,event_time REAL NOT NULL,received REAL NOT NULL,expires REAL,bytes INTEGER NOT NULL,event TEXT NOT NULL,
                UNIQUE(archive,event_id)
            );
            CREATE INDEX IF NOT EXISTS eventbridge_archived_events_time ON eventbridge_archived_events(archive,event_time,sequence);
            CREATE INDEX IF NOT EXISTS eventbridge_archived_events_expiry ON eventbridge_archived_events(expires);
            CREATE TABLE IF NOT EXISTS eventbridge_replays (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,archive INTEGER NOT NULL,document TEXT NOT NULL,
                cutoff INTEGER NOT NULL,cursor_time REAL NOT NULL,cursor_sequence INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(account,region,name)
            );
            CREATE INDEX IF NOT EXISTS eventbridge_replays_state ON eventbridge_replays(json_extract(document,'$.State'));
            CREATE INDEX IF NOT EXISTS eventbridge_replays_expiry ON eventbridge_replays(json_extract(document,'$.ReplayEndTime'));"
        )?;
        #[cfg(feature = "cloudwatch")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS cloudwatch_metrics (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                namespace TEXT NOT NULL,
                name TEXT NOT NULL,
                dimensions TEXT NOT NULL,
                updated REAL NOT NULL,
                UNIQUE(account,region,namespace,name,dimensions)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_samples (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                metric INTEGER NOT NULL REFERENCES cloudwatch_metrics(id) ON DELETE CASCADE,
                timestamp REAL NOT NULL,
                unit TEXT NOT NULL,
                resolution INTEGER NOT NULL,
                sample_count REAL NOT NULL,
                sum REAL NOT NULL,
                minimum REAL NOT NULL,
                maximum REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS cloudwatch_samples_time ON cloudwatch_samples(metric,timestamp);
            CREATE TABLE IF NOT EXISTS cloudwatch_metric_receipts (
                account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region,id)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_log_samples (
                account TEXT NOT NULL,region TEXT NOT NULL,id TEXT NOT NULL,
                sample INTEGER REFERENCES cloudwatch_samples(id) ON DELETE SET NULL,
                document TEXT,
                PRIMARY KEY(account,region,id)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_metric_streams (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_stream_records (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                target TEXT NOT NULL, payload BLOB NOT NULL, available REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT,
                FOREIGN KEY(account,region,name) REFERENCES cloudwatch_metric_streams(account,region,name) ON DELETE CASCADE
            );
            DROP INDEX IF EXISTS cloudwatch_stream_records_due;
            CREATE INDEX IF NOT EXISTS cloudwatch_stream_records_stream_due ON cloudwatch_stream_records(account,region,name,available,id);
            CREATE TABLE IF NOT EXISTS cloudwatch_enrichment (
                account TEXT NOT NULL,region TEXT NOT NULL,document TEXT NOT NULL,PRIMARY KEY(account,region)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_resource_metrics (
                account TEXT NOT NULL,region TEXT NOT NULL,arn TEXT NOT NULL,document TEXT NOT NULL,identity TEXT NOT NULL,
                PRIMARY KEY(account,region,arn)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_query_definitions (
                account TEXT NOT NULL, region TEXT NOT NULL, id TEXT NOT NULL, path TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(account,region,id), UNIQUE(account,region,path)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_dashboards (
                account TEXT NOT NULL,
                partition TEXT NOT NULL,
                name TEXT NOT NULL,
                body TEXT NOT NULL,
                modified REAL NOT NULL,
                tags TEXT NOT NULL,
                PRIMARY KEY(account,partition,name)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_contributor_rules (
                id TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                document TEXT NOT NULL,tags TEXT NOT NULL,UNIQUE(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_contributor_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,rule_id TEXT NOT NULL REFERENCES cloudwatch_contributor_rules(id) ON DELETE CASCADE,
                timestamp REAL NOT NULL,keys TEXT NOT NULL,value REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS cloudwatch_contributor_event_range ON cloudwatch_contributor_events(rule_id,timestamp,id);
            CREATE INDEX IF NOT EXISTS cloudwatch_contributor_rule_watermark ON cloudwatch_contributor_events(rule_id,id);
            CREATE INDEX IF NOT EXISTS cloudwatch_contributor_event_expiration ON cloudwatch_contributor_events(timestamp);
            CREATE TABLE IF NOT EXISTS cloudwatch_anomaly_detectors (
                account TEXT NOT NULL, region TEXT NOT NULL, identity TEXT NOT NULL,
                id TEXT NOT NULL, document TEXT NOT NULL,
                PRIMARY KEY(account,region,identity), UNIQUE(account,region,id)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_alarms (
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                document TEXT NOT NULL,
                tags TEXT NOT NULL,
                evaluated_boundary INTEGER NOT NULL DEFAULT 0,
                evaluated_sample INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_mute_rules (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,document TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_muted_alarms (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                PRIMARY KEY(account,region,name),
                FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_alarm_suppression (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,
                phase TEXT,started REAL,transitioned REAL,pending_old TEXT,
                PRIMARY KEY(account,region,name),
                FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_remote_tracking_alarms (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,policy TEXT NOT NULL,direction TEXT NOT NULL,
                PRIMARY KEY(account,region,name),UNIQUE(policy,direction),
                FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_tracking_updates (
                account TEXT NOT NULL,region TEXT NOT NULL,token TEXT NOT NULL,document TEXT NOT NULL,result TEXT NOT NULL,
                PRIMARY KEY(account,region,token)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_deleted_scaling_policies (
                account TEXT NOT NULL,region TEXT NOT NULL,policy TEXT NOT NULL,
                PRIMARY KEY(account,region,policy)
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_alarm_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                timestamp REAL NOT NULL,
                kind TEXT NOT NULL,
                summary TEXT NOT NULL,
                data TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS cloudwatch_alarm_history_owner ON cloudwatch_alarm_history(account,region,name,id);
            CREATE TABLE IF NOT EXISTS cloudwatch_alarm_actions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                account TEXT NOT NULL,
                region TEXT NOT NULL,
                name TEXT NOT NULL,
                target TEXT NOT NULL,
                message TEXT NOT NULL,
                subject TEXT NOT NULL,
                available REAL NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS cloudwatch_scaling_firings (
                account TEXT NOT NULL,region TEXT NOT NULL,name TEXT NOT NULL,last REAL NOT NULL,
                PRIMARY KEY(account,region,name),
                FOREIGN KEY(account,region,name) REFERENCES cloudwatch_alarms(account,region,name) ON DELETE CASCADE
            );",
        )?;
        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_remote_tracking_alarms') WHERE name='revision')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE cloudwatch_remote_tracking_alarms ADD COLUMN revision TEXT NOT NULL DEFAULT '';")?;
        }
        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_alarms') WHERE name='remote_sns')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE cloudwatch_alarms ADD COLUMN remote_sns INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN remote_sns INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN event_id TEXT NOT NULL DEFAULT '';
                CREATE INDEX cloudwatch_alarm_remote_order ON cloudwatch_alarm_actions(account,region,name,target,id) WHERE remote_sns=1;
                COMMIT;")?;
        }
        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_alarms') WHERE name='remote_autoscaling')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN; ALTER TABLE cloudwatch_alarms ADD COLUMN remote_autoscaling INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN remote_autoscaling INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN scaling_batch TEXT;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN scaling_group TEXT NOT NULL DEFAULT '';
                CREATE INDEX cloudwatch_alarm_remote_scaling ON cloudwatch_alarm_actions(account,region,scaling_group,id) WHERE remote_autoscaling=1; COMMIT;")?;
        }

        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_alarms') WHERE name='remote_applicationautoscaling')", [], |r| r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN; ALTER TABLE cloudwatch_alarms ADD COLUMN remote_applicationautoscaling INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_alarm_actions ADD COLUMN remote_applicationautoscaling INTEGER NOT NULL DEFAULT 0;
                CREATE INDEX cloudwatch_alarm_remote_application_scaling ON cloudwatch_alarm_actions(account,region,scaling_group,id) WHERE remote_applicationautoscaling=1; COMMIT;")?;
        }

        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_alarm_history') WHERE name='alarm_type')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("ALTER TABLE cloudwatch_alarm_history ADD COLUMN alarm_type TEXT NOT NULL DEFAULT 'MetricAlarm';")?;
        }

        #[cfg(feature = "cloudwatch")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('cloudwatch_metric_streams') WHERE name='remote_firehose')", [], |r|r.get::<_,bool>(0))? {
            connection.execute_batch("BEGIN;
                ALTER TABLE cloudwatch_metric_streams ADD COLUMN remote_firehose INTEGER NOT NULL DEFAULT 0;
                ALTER TABLE cloudwatch_stream_records ADD COLUMN remote_firehose INTEGER NOT NULL DEFAULT 0;
                CREATE INDEX cloudwatch_stream_remote_order ON cloudwatch_stream_records(account,region,name,target,id) WHERE remote_firehose=1;
                COMMIT;")?;
        }
        #[cfg(feature = "stepfunctions")]
        connection.execute_batch(
            "CREATE TABLE IF NOT EXISTS stepfunctions_iam_sources(account TEXT NOT NULL,partition TEXT NOT NULL,identity_id TEXT NOT NULL,source TEXT NOT NULL,PRIMARY KEY(account,partition,identity_id));
            CREATE TABLE IF NOT EXISTS stepfunctions_machines (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, tags TEXT NOT NULL,
                PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_versions (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version INTEGER NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,name,version),
                FOREIGN KEY(account,region,name) REFERENCES stepfunctions_machines(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_aliases (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, alias TEXT NOT NULL,
                document TEXT NOT NULL, PRIMARY KEY(account,region,name,alias),
                FOREIGN KEY(account,region,name) REFERENCES stepfunctions_machines(account,region,name) ON DELETE CASCADE
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_executions (
                arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, machine TEXT NOT NULL, name TEXT NOT NULL,
                document TEXT NOT NULL, snapshot TEXT NOT NULL, runtime TEXT NOT NULL,
                status TEXT NOT NULL, available REAL NOT NULL, created REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS stepfunctions_executions_due ON stepfunctions_executions(status,available);
            CREATE TABLE IF NOT EXISTS stepfunctions_map_runs(arn TEXT PRIMARY KEY,account TEXT NOT NULL,region TEXT NOT NULL,parent TEXT NOT NULL,document TEXT NOT NULL,runtime TEXT NOT NULL,created REAL NOT NULL);
            CREATE INDEX IF NOT EXISTS stepfunctions_map_parent ON stepfunctions_map_runs(account,region,parent);
            CREATE TABLE IF NOT EXISTS stepfunctions_map_exports(map_run TEXT PRIMARY KEY REFERENCES stepfunctions_map_runs(arn) ON DELETE CASCADE,created REAL NOT NULL,available REAL NOT NULL,attempts INTEGER NOT NULL DEFAULT 0);
            CREATE INDEX IF NOT EXISTS stepfunctions_map_exports_due ON stepfunctions_map_exports(available,created);
            CREATE TABLE IF NOT EXISTS stepfunctions_map_children(map_run TEXT NOT NULL REFERENCES stepfunctions_map_runs(arn) ON DELETE CASCADE,item INTEGER NOT NULL,execution TEXT NOT NULL REFERENCES stepfunctions_executions(arn) ON DELETE CASCADE,PRIMARY KEY(map_run,item));
            CREATE TABLE IF NOT EXISTS stepfunctions_events (
                id INTEGER PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, document TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_execution_logs (
                execution TEXT PRIMARY KEY REFERENCES stepfunctions_executions(arn) ON DELETE CASCADE,
                account TEXT NOT NULL,region TEXT NOT NULL,log_group TEXT NOT NULL,log_stream TEXT NOT NULL,
                level TEXT NOT NULL,include_data INTEGER NOT NULL,automatic INTEGER NOT NULL,remote INTEGER,
                sequence INTEGER NOT NULL DEFAULT 0,attempts INTEGER NOT NULL DEFAULT 0,
                available REAL NOT NULL DEFAULT 0,last_error TEXT
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_log_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                execution TEXT NOT NULL REFERENCES stepfunctions_execution_logs(execution) ON DELETE CASCADE,
                timestamp INTEGER NOT NULL,message TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS stepfunctions_log_order ON stepfunctions_log_events(execution,id);
            CREATE TABLE IF NOT EXISTS stepfunctions_activities (
                account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, document TEXT NOT NULL,
                tags TEXT NOT NULL, PRIMARY KEY(account,region,name)
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_tasks (
                id TEXT PRIMARY KEY, execution TEXT NOT NULL REFERENCES stepfunctions_executions(arn) ON DELETE CASCADE,
                resource TEXT NOT NULL, input TEXT NOT NULL, deadline REAL NOT NULL,
                claimed INTEGER NOT NULL DEFAULT 0, version TEXT, outcome TEXT, completed REAL, child TEXT
            );
            CREATE INDEX IF NOT EXISTS stepfunctions_tasks_pending ON stepfunctions_tasks(claimed,deadline);
            CREATE TABLE IF NOT EXISTS stepfunctions_ecs (
                id TEXT PRIMARY KEY, execution TEXT NOT NULL, account TEXT NOT NULL, region TEXT NOT NULL,
                resource TEXT NOT NULL, request TEXT NOT NULL, response TEXT, remote INTEGER NOT NULL,
                dispatched INTEGER NOT NULL DEFAULT 0, claimed INTEGER NOT NULL DEFAULT 0,
                available REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT
            );
            CREATE INDEX IF NOT EXISTS stepfunctions_ecs_due ON stepfunctions_ecs(claimed,available);
            CREATE TABLE IF NOT EXISTS stepfunctions_callbacks (
                token TEXT PRIMARY KEY, execution TEXT NOT NULL REFERENCES stepfunctions_executions(arn) ON DELETE CASCADE,
                task TEXT UNIQUE REFERENCES stepfunctions_tasks(id) ON DELETE SET NULL,
                heartbeat_seconds INTEGER, heartbeat REAL, submitted REAL DEFAULT 0, timeout_seconds INTEGER NOT NULL DEFAULT 31536000
            );
            CREATE TABLE IF NOT EXISTS stepfunctions_history (
                execution TEXT NOT NULL REFERENCES stepfunctions_executions(arn) ON DELETE CASCADE,
                id INTEGER NOT NULL, document TEXT NOT NULL, PRIMARY KEY(execution,id)
            );"
        )?;
        #[cfg(feature = "stepfunctions")]
        {
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_executions') WHERE name='event_remote')", [], |r|r.get::<_,bool>(0))? {
                // Existing executions retain their original local EventBridge authority.
                connection.execute("ALTER TABLE stepfunctions_executions ADD COLUMN event_remote INTEGER DEFAULT 0", [])?;
            }
            stepfunctions_execution_names(&connection)?;
            for (column, definition) in [("attempts", "INTEGER NOT NULL DEFAULT 0"), ("available", "REAL NOT NULL DEFAULT 0"), ("last_error", "TEXT")] {
                if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_events') WHERE name=?1)", [column], |r|r.get::<_,bool>(0))? {
                    connection.execute(&format!("ALTER TABLE stepfunctions_events ADD COLUMN {column} {definition}"), [])?;
                }
            }
            connection.execute("CREATE INDEX IF NOT EXISTS stepfunctions_event_execution ON stepfunctions_events(json_extract(document,'$.detail.executionArn'),id)", [])?;

            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_tasks') WHERE name='child')", [], |row|row.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE stepfunctions_tasks ADD COLUMN child TEXT", [])?;
            }
            for column in ["scheduled_at", "started_at"] {
                if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_tasks') WHERE name=?1)", [column], |row|row.get::<_,bool>(0))? {
                    connection.execute(&format!("ALTER TABLE stepfunctions_tasks ADD COLUMN {column} REAL"), [])?;
                }
            }
            connection.execute("CREATE INDEX IF NOT EXISTS stepfunctions_tasks_child ON stepfunctions_tasks(child)", [])?;
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_callbacks') WHERE name='submitted')", [], |row|row.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE stepfunctions_callbacks ADD COLUMN submitted REAL DEFAULT 0", [])?;
            }
            if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('stepfunctions_callbacks') WHERE name='timeout_seconds')", [], |row|row.get::<_,bool>(0))? {
                connection.execute("ALTER TABLE stepfunctions_callbacks ADD COLUMN timeout_seconds INTEGER NOT NULL DEFAULT 31536000", [])?;
            }
        }
        #[cfg(any(feature = "stepfunctions", feature = "scheduler", feature = "logs", feature = "sqs", feature = "kinesis", feature = "s3", feature = "autoscaling", feature = "lambda", feature = "route53"))]
        connection.execute_batch("CREATE TABLE IF NOT EXISTS service_metric_owners (
            account TEXT NOT NULL, region TEXT NOT NULL, namespace TEXT NOT NULL, remote INTEGER NOT NULL,
            PRIMARY KEY(account,region,namespace)
        ); CREATE TABLE IF NOT EXISTS service_metric_pending (
            id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, document TEXT NOT NULL,
            remote INTEGER NOT NULL, available REAL NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0
        ); CREATE INDEX IF NOT EXISTS service_metric_due ON service_metric_pending(available);")?;
        #[cfg(feature = "eks")]
        crate::eks::security::migrate(&connection)?;
        for (enabled, table) in [
            (cfg!(feature = "lambda"), "lambda_events"),
            (cfg!(feature = "sns"), "sns_deliveries"),
            (cfg!(feature = "eventbridge"), "eventbridge_deliveries"),
        ] {
            if enabled
                && !connection.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='chain_depth')",
                    [table],
                    |row| row.get::<_, bool>(0),
                )?
            {
                connection.execute(
                    &format!(
                        "ALTER TABLE {table} ADD COLUMN chain_depth INTEGER NOT NULL DEFAULT 0"
                    ),
                    [],
                )?;
            }
        }
        #[cfg(feature = "lambda")]
        if !connection.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_events') WHERE name='dead_letter')", [], |row| row.get::<_,bool>(0))? {
            connection.execute("ALTER TABLE lambda_events ADD COLUMN dead_letter TEXT", [])?;
        }

        #[cfg(feature = "s3")]
        {
            let local: bool = connection.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name='kms_keys')", [], |r| r.get(0))?;
            connection.execute("UPDATE s3_buckets SET configuration=json_set(configuration,'$.kms_source',?1) WHERE json_type(configuration,'$.kms_source') IS NULL", [if local { "local" } else { "kms" }])?;
        }
        Ok(Self {
            #[cfg(feature = "servicediscovery")]
            discovery_limits: Mutex::new(crate::servicediscovery::limits::Limits::default()),
            #[cfg(feature = "cloudfront")]
            edge_cache: Default::default(),
            #[cfg(feature = "apigatewayv2")]
            gateway_connections: Default::default(),
            #[cfg(feature = "logs")]
            logs_live_sessions: Mutex::new(std::collections::HashMap::new()),
            #[cfg(feature = "eventbridgev2")]
            eventbridgev2_inflight: Mutex::new(std::collections::HashSet::new()),
            #[cfg(feature = "eks")]
            eks_native: std::sync::atomic::AtomicBool::new(false),
            #[cfg(feature = "pipes")]
            pipes_inflight: Mutex::new(std::collections::HashSet::new()),
            #[cfg(feature = "msk")]
            msk_pipe_inflight: Mutex::new(std::collections::HashSet::new()),
            #[cfg(all(feature = "eks", feature = "discovery"))]
            eks_networks: tokio::sync::Mutex::new(()),
            #[cfg(all(feature = "eks", feature = "discovery"))]
            eks_scaling: tokio::sync::Mutex::new(()),
            #[cfg(all(feature = "ecs", feature = "discovery"))]
            ecs_balancers: tokio::sync::Mutex::new(()),
            #[cfg(all(feature = "ecs", feature = "discovery"))]
            ecs_roles: tokio::sync::Mutex::new(()),
            #[cfg(feature = "kinesis")]
            kinesis_shutting_down: std::sync::atomic::AtomicBool::new(false),
            #[cfg(all(feature = "apigatewayv2", feature = "discovery"))]
            gateway_networks: tokio::sync::Mutex::new(()),
            #[cfg(any(feature = "autoscaling", feature = "eks"))]
            autoscaling_targets: tokio::sync::Mutex::new(()),
            #[cfg(all(feature = "applicationautoscaling", feature = "discovery"))]
            application_scaling_roles: tokio::sync::Mutex::new(()),
            connection: Mutex::new(connection),
            _lock: lock,
            #[cfg(feature = "ec2")]
            ec2_operations: tokio::sync::Mutex::new(()),
            #[cfg(feature = "route53resolver")]
            resolver_operations: tokio::sync::Mutex::new(()),
        })
    }

    pub fn lock(&self) -> Result<MutexGuard<'_, Connection>, crate::Error> {
        self.connection
            .lock()
            .map_err(|_| crate::Error::internal("State lock is poisoned"))
    }
}

// Targets may be aliases, and event-source mappings outlive their functions.
// Rebuild the former exact-version foreign keys atomically, preserving all rows,
// including mappings in a database opened by a build without the SQS feature.
#[cfg(feature = "lambda")]
fn lambda_targets(connection: &Connection) -> rusqlite::Result<()> {
    let tx = connection.unchecked_transaction()?;
    for (table, columns) in [
        (
            "lambda_event_configs",
            "account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL, PRIMARY KEY(account,region,name,version)",
        ),
        (
            "lambda_events",
            "id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, payload BLOB NOT NULL, created REAL NOT NULL, available REAL NOT NULL, claimed INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0, failures INTEGER NOT NULL DEFAULT 0, terminal TEXT, response BLOB",
        ),
        (
            "lambda_mappings",
            "id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, source TEXT NOT NULL, name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL, tags TEXT NOT NULL, pending TEXT NOT NULL DEFAULT '[]', window_started REAL, claimed INTEGER NOT NULL DEFAULT 0, next_poll REAL NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0",
        ),
    ] {
        let constrained: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_list(?1))",
            [table],
            |r| r.get(0),
        )?;
        if constrained {
            tx.execute_batch(&format!(
                "ALTER TABLE {table} RENAME TO {table}_previous;
                CREATE TABLE {table} ({columns});
                INSERT INTO {table} SELECT * FROM {table}_previous;
                DROP TABLE {table}_previous;"
            ))?;
        } else {
            tx.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {table} ({columns});"))?;
        }
    }
    let executed: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM pragma_table_info('lambda_events') WHERE name='executed_version')", [], |r| r.get(0))?;
    if !executed {
        tx.execute_batch("ALTER TABLE lambda_events ADD COLUMN executed_version TEXT;")?;
    }
    tx.execute_batch(
        "CREATE INDEX IF NOT EXISTS lambda_events_ready ON lambda_events(claimed,available);",
    )?;
    tx.commit()
}

// Kafka mappings distinguish topics within one cluster. Rebuild the former
// table-level uniqueness constraint without cascading deletion into checkpoints.
#[cfg(feature = "lambda")]
fn lambda_mapping_topics(connection: &Connection) -> rusqlite::Result<()> {
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='lambda_mappings')",
        [],
        |r| r.get(0),
    )?;
    if !exists {
        return Ok(());
    }
    let old: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_index_list('lambda_mappings') WHERE origin='u')",
        [],
        |r| r.get(0),
    )?;
    if old {
        connection.pragma_update(None, "foreign_keys", false)?;
        let result = (|| -> rusqlite::Result<()> {
            let tx = connection.unchecked_transaction()?;
            tx.execute_batch("CREATE TABLE lambda_mappings_new (
                id TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, source TEXT NOT NULL,
                name TEXT NOT NULL, version TEXT NOT NULL, document TEXT NOT NULL, tags TEXT NOT NULL,
                pending TEXT NOT NULL DEFAULT '[]', window_started REAL, claimed INTEGER NOT NULL DEFAULT 0,
                next_poll REAL NOT NULL DEFAULT 0, revision INTEGER NOT NULL DEFAULT 0);
                INSERT INTO lambda_mappings_new SELECT * FROM lambda_mappings;
                DROP TABLE lambda_mappings;
                ALTER TABLE lambda_mappings_new RENAME TO lambda_mappings;")?;
            let broken: bool = tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)",
                [],
                |r| r.get(0),
            )?;
            if broken {
                return Err(rusqlite::Error::InvalidQuery);
            }
            tx.commit()
        })();
        connection.pragma_update(None, "foreign_keys", true)?;
        result?;
    }
    connection.execute_batch("CREATE UNIQUE INDEX IF NOT EXISTS lambda_mapping_target ON lambda_mappings(account,region,source,name,version,CASE WHEN source LIKE 'arn:%:kafka:%' THEN COALESCE(json_extract(document,'$.Topics[0]'),'') ELSE '' END);")
}

// Express names are reusable; Standard names remain unique through their execution ARN.
// Rebuild without cascading into pending tasks, callback tokens or history.
#[cfg(feature = "stepfunctions")]
fn stepfunctions_execution_names(connection: &Connection) -> rusqlite::Result<()> {
    let old: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_index_list('stepfunctions_executions') WHERE origin='u')",
        [], |row| row.get(0),
    )?;
    if !old {
        return Ok(());
    }
    connection.pragma_update(None, "foreign_keys", false)?;
    let result = (|| -> rusqlite::Result<()> {
        let tx = connection.unchecked_transaction()?;
        tx.execute_batch("CREATE TABLE stepfunctions_executions_new (
            arn TEXT PRIMARY KEY, account TEXT NOT NULL, region TEXT NOT NULL, machine TEXT NOT NULL, name TEXT NOT NULL,
            document TEXT NOT NULL, snapshot TEXT NOT NULL, runtime TEXT NOT NULL,
            status TEXT NOT NULL, available REAL NOT NULL, created REAL NOT NULL, event_remote INTEGER DEFAULT 0);
            INSERT INTO stepfunctions_executions_new(arn,account,region,machine,name,document,snapshot,runtime,status,available,created,event_remote)
                SELECT arn,account,region,machine,name,document,snapshot,runtime,status,available,created,event_remote FROM stepfunctions_executions;
            DROP TABLE stepfunctions_executions;
            ALTER TABLE stepfunctions_executions_new RENAME TO stepfunctions_executions;
            CREATE INDEX stepfunctions_executions_due ON stepfunctions_executions(status,available);")?;
        let broken: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_foreign_key_check)",
            [],
            |row| row.get(0),
        )?;
        if broken {
            return Err(rusqlite::Error::InvalidQuery);
        }
        tx.commit()
    })();
    connection.pragma_update(None, "foreign_keys", true)?;
    result
}
