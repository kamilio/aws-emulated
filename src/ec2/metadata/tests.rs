use super::*;

fn catalog() -> (Connection, Context) {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE ec2_resources(account TEXT, region TEXT, kind TEXT, id TEXT, document TEXT, PRIMARY KEY(account,region,kind,id));").unwrap();
    let ctx = Context {
        account: "123456789012".into(),
        region: "us-east-1".into(),
        endpoint: String::new(),
        access_key: String::new(),
        identity: None,
    };
    (db, ctx)
}

async fn read(
    db: &Connection,
    ctx: &Context,
    instance: &Value,
    attrs: &mut Value,
    key: &str,
) -> String {
    let response = content(db, ctx, instance, attrs, &format!("meta-data/{key}")).unwrap();
    let body = axum::body::to_bytes(response.into_body(), 65536)
        .await
        .unwrap();
    String::from_utf8(body.to_vec()).unwrap()
}

#[tokio::test]
async fn interfaces_use_live_assignments_and_device_zero() {
    let (db, ctx) = catalog();
    let instance = json!({"networkInterfaceSet":[{"networkInterfaceId":"eni-b"},{"networkInterfaceId":"eni-a"}]});
    let mut attrs = json!({});
    save(&db,&ctx,"vpc","vpc-a",&json!({"cidrBlock":"10.0.0.0/16","cidrBlockAssociationSet":[{"cidrBlock":"10.0.0.0/16"},{"cidrBlock":"10.1.0.0/16"}]})).unwrap();
    save(
        &db,
        &ctx,
        "subnet",
        "subnet-a",
        &json!({"subnetId":"subnet-a","cidrBlock":"10.0.1.0/24",
            "ipv6CidrBlockAssociationSet":[{"ipv6CidrBlock":"2001:db8::/64","ipv6CidrBlockState":{"state":"associated"}}]}),
    )
    .unwrap();
    let eni = json!({
        "networkInterfaceId":"eni-a","macAddress":"02:00:00:00:00:01","ownerId":ctx.account,
        "subnetId":"subnet-a","vpcId":"vpc-a","attachment":{"deviceIndex":0,"networkCardIndex":0},
        "privateDnsName":"private.test","association":{"publicDnsName":"public.test"},
        "privateIpAddressesSet":[{"privateIpAddress":"10.0.1.4"}],
        "ipv6AddressesSet":[{"ipv6Address":"2001:db8::4"},{"ipv6Address":"2001:db8::5","isPrimaryIpv6":true}],
        "groupSet":[{"groupName":"app","groupId":"sg-a"}]
    });
    save(&db, &ctx, "network-interface", "eni-a", &eni).unwrap();
    let mut second = eni.clone();
    second["networkInterfaceId"] = json!("eni-b");
    second["macAddress"] = json!("02:00:00:00:00:02");
    second["attachment"]["deviceIndex"] = json!(1);
    second["ipv6AddressesSet"] = json!([{"ipv6Address":"2001:db8::6"}]);
    second["groupSet"] = json!([{"groupName":"db","groupId":"sg-b"}]);
    save(&db, &ctx, "network-interface", "eni-b", &second).unwrap();
    let base = "network/interfaces/macs/02:00:00:00:00:01/";
    for (key, value) in [
        ("mac", "02:00:00:00:00:01"),
        ("ipv6", "2001:db8::4"),
        ("security-groups", "app\ndb"),
        (
            "network/interfaces/macs/",
            "02:00:00:00:00:01/\n02:00:00:00:00:02/",
        ),
    ] {
        assert_eq!(read(&db, &ctx, &instance, &mut attrs, key).await, value);
    }
    for (key, value) in [
        ("mac", "02:00:00:00:00:01"),
        ("device-number", "0"),
        ("network-card", "0"),
        ("interface-id", "eni-a"),
        ("owner-id", "123456789012"),
        ("subnet-id", "subnet-a"),
        ("vpc-id", "vpc-a"),
        ("security-groups", "app"),
        ("security-group-ids", "sg-a"),
        ("local-hostname", "private.test"),
        ("public-hostname", "public.test"),
        ("local-ipv4s", "10.0.1.4"),
        ("ipv6s", "2001:db8::4\n2001:db8::5"),
        ("vpc-ipv4-cidr-block", "10.0.0.0/16"),
        ("vpc-ipv4-cidr-blocks", "10.0.0.0/16\n10.1.0.0/16"),
        ("subnet-ipv4-cidr-block", "10.0.1.0/24"),
    ] {
        assert_eq!(
            read(&db, &ctx, &instance, &mut attrs, &format!("{base}{key}")).await,
            value
        );
    }
    let path = format!("{base}ipv6-prefix");
    let request = json!({"NetworkInterfaceId":"eni-a","Ipv6Prefix.1":"2001:db8:0:0:2::/80","Ipv6Prefix.2":"2001:db8:0:0:3::/80"});
    super::super::ipv6::control(&db, &ctx, "AssignIpv6Addresses", &request).unwrap();
    assert_eq!(
        read(&db, &ctx, &instance, &mut attrs, &path).await,
        "2001:db8:0:0:2::/80\n2001:db8:0:0:3::/80"
    );
    super::super::ipv6::control(&db, &ctx, "UnassignIpv6Addresses", &request).unwrap();
    assert_eq!(
        content(
            &db,
            &ctx,
            &instance,
            &mut attrs,
            &format!("meta-data/{path}")
        )
        .unwrap_err()
        .status,
        StatusCode::NOT_FOUND
    );
    assert!(
        !read(&db, &ctx, &instance, &mut attrs, base)
            .await
            .contains("ipv6-prefix")
    );
}

#[tokio::test]
async fn placement_and_block_devices_at_last_start() {
    let (db, ctx) = catalog();
    let mut instance = json!({
        "rootDeviceName":"/dev/xvda","placement":{"availabilityZone":"us-east-1b","partitionNumber":0,"groupName":"workers"},
        "blockDeviceMapping":[{"deviceName":"/dev/xvda","ebs":{}},{"deviceName":"/dev/sdf","ebs":{}}]
    });
    let mut attrs = json!({"bootDevices":boot_devices(&instance)});
    instance["blockDeviceMapping"]
        .as_array_mut()
        .unwrap()
        .push(json!({"deviceName":"/dev/sdg","ebs":{}}));
    for (key, value) in [
        ("placement/availability-zone-id", "use1-az2"),
        ("placement/partition-number", "0"),
        ("placement/group-name", "workers"),
        ("instance-life-cycle", "on-demand"),
        ("block-device-mapping/", "ami\nebs1\nroot"),
        ("block-device-mapping/root", "/dev/xvda"),
        ("block-device-mapping/ebs1", "/dev/sdf"),
    ] {
        assert_eq!(read(&db, &ctx, &instance, &mut attrs, key).await, value);
    }
    attrs["bootDevices"] = boot_devices(&instance);
    instance["instanceLifecycle"] = json!("spot");
    assert_eq!(
        read(
            &db,
            &ctx,
            &instance,
            &mut attrs,
            "block-device-mapping/ebs2"
        )
        .await,
        "/dev/sdg"
    );
    assert_eq!(
        read(&db, &ctx, &instance, &mut attrs, "instance-life-cycle").await,
        "spot"
    );
}
