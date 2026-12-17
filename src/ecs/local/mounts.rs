//! Anonymous task volumes exposed through explicit path-valued process inputs.
use super::*;

pub(super) fn validate(definition: &Value) -> Result<(), Error> {
    for volume in definition["volumes"].as_array().into_iter().flatten() {
        if !definition["containerDefinitions"].as_array().into_iter().flatten().any(|container|
            container["mountPoints"].as_array().into_iter().flatten().any(|mount| mount["sourceVolume"] == volume["name"])) { continue; }
        if volume["configuredAtLaunch"] == true
            || volume["host"]["sourcePath"].as_str().is_some_and(|p| !p.is_empty())
            || ["dockerVolumeConfiguration", "s3filesVolumeConfiguration", "fsxWindowsFileServerVolumeConfiguration"].iter().any(|key| volume.get(*key).is_some()) {
            return Err(Error::unsupported("Local ECS supports anonymous task volumes only"));
        }
        if let Some(config)=volume.get("efsVolumeConfiguration") {
            if !cfg!(feature="efs") {return Err(Error::unsupported("Local ECS EFS volumes require the EFS module in the same process"));}
            if config["authorizationConfig"].get("accessPointId").is_some() || config["authorizationConfig"]["iam"]=="ENABLED" {return Err(Error::unsupported("Local ECS EFS access points and IAM mount authorization"));}
            if config["rootDirectory"].as_str().is_some_and(|p|p!="/" && !clean(p)) {return Err(invalid("EFS rootDirectory must be normalized and absolute"));}
        }
    }
    for container in definition["containerDefinitions"].as_array().into_iter().flatten() {
        let mounts = container["mountPoints"].as_array().expect("validated mount points");
        for (index, mount) in mounts.iter().enumerate() {
            let destination = required(mount, "containerPath")?;
            if mount["readOnly"] == true {
                return Err(Error::unsupported("Local ECS readOnly mounts cannot be enforced for installed programs"));
            }
            if !clean(destination) || mounts[..index].iter().any(|other| {
                let other = other["containerPath"].as_str().unwrap();
                Path::new(destination).starts_with(other) || Path::new(other).starts_with(destination)
            }) {
                return Err(Error::unsupported("Local ECS mount destinations must be normalized and nonoverlapping"));
            }
        }
        for field in ["entryPoint", "command"] {
            for value in container[field].as_array().into_iter().flatten() {
                path(container, value.as_str().ok_or_else(|| invalid(format!("Invalid local {field}")))?, Path::new("/local-task"))?;
            }
        }
        for item in container["environment"].as_array().into_iter().flatten() {
            path(container, item["value"].as_str().unwrap_or_default(), Path::new("/local-task"))?;
        }
    }
    Ok(())
}
fn clean(value: &str) -> bool {
    value.starts_with('/') && !value.contains('\0') && value.split('/').skip(1).all(|part| !matches!(part, "" | "." | ".."))
}
/// Map only complete path values. Shell/JS code and structured strings are not rewritten.
pub(super) fn path(container: &Value, value: &str, root: &Path) -> Result<Option<PathBuf>, Error> {
    for mount in container["mountPoints"].as_array().into_iter().flatten() {
        let destination = required(mount, "containerPath")?;
        if value == destination || value.strip_prefix(destination).is_some_and(|rest| rest.starts_with('/')) {
            if !clean(value) { return Err(Error::unsupported("Local ECS volume path values must be normalized absolute paths")); }
            let suffix = Path::new(value).strip_prefix(destination).expect("matched mount");
            let directory = root.join("volumes").join(required(mount,"sourceVolume")?);
            return Ok(Some(if suffix.as_os_str().is_empty() { directory } else { directory.join(suffix) }));
        }
    }
    for mount in container["mountPoints"].as_array().into_iter().flatten() {
        let destination = required(mount, "containerPath")?;
        if value.match_indices(destination).any(|(index,_)| value[index+destination.len()..].chars().next().is_none_or(|ch| !ch.is_alphanumeric() && !matches!(ch, '-' | '_' | '.'))) {
            return Err(Error::unsupported("Local ECS mount paths embedded in code or structured values are unsupported; pass a path argument or environment value"));
        }
    }
    Ok(None)
}
pub(super) fn value(container: &Value, value: &str, root: &Path) -> Result<String, Error> {
    Ok(path(container,value,root)?.map(|p| p.to_string_lossy().into_owned()).unwrap_or_else(|| value.to_owned()))
}
pub(super) fn prepare(container: &Value, root: &Path) -> Result<(), Error> {
    for mount in container["mountPoints"].as_array().into_iter().flatten() {
        fs::DirBuilder::new().recursive(true).mode(0o700)
            .create(root.join("volumes").join(required(mount,"sourceVolume")?)).map_err(io)?;
    }
    // ECS/Docker creates a missing working directory. Only materialize paths
    // inside the task's anonymous volumes; host directories retain validation.
    if let Some(directory) = container["workingDirectory"].as_str() {
        if let Some(directory) = path(container, directory, root)? {
            fs::DirBuilder::new().recursive(true).mode(0o700)
                .create(directory).map_err(io)?;
        }
    }
    Ok(())
}

#[cfg(feature="efs")]
pub(super) fn efs(tasks:&runtime::Tasks,task:&Value,internal:&Value,container:&Value,root:&Path)->Result<(),Error> {
    let arn=required(task,"taskArn")?;
    let ctx=Context{account:arn.split(':').nth(4).unwrap().into(),region:arn.split(':').nth(3).unwrap().into(),endpoint:String::new(),identity:None,access_key:String::new()};
    for volume in internal["definition"]["volumes"].as_array().into_iter().flatten() {
        let Some(config)=volume.get("efsVolumeConfiguration") else {continue};
        if !container["mountPoints"].as_array().into_iter().flatten().any(|mount|mount["sourceVolume"]==volume["name"]) {continue;}
        let path=crate::efs::native_path(&tasks.store,&ctx,required(config,"fileSystemId")?,true)?;
        let relative=config["rootDirectory"].as_str().unwrap_or("/").trim_start_matches('/');
        let path=path.join(relative);
        if !path.is_dir() {return Err(invalid("EFS rootDirectory does not exist"));}
        let mount=root.join("volumes").join(required(volume,"name")?);
        fs::create_dir_all(mount.parent().unwrap()).map_err(io)?;
        if let Ok(target)=fs::read_link(&mount) {if target!=path {return Err(invalid("EFS mount target changed"));}}
        else {std::os::unix::fs::symlink(path,mount).map_err(io)?;}
    }Ok(())
}
