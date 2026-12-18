// CPU, memory, topology and address limits from the AWS EC2 Instance Types Guide.
// https://docs.aws.amazon.com/ec2/latest/instancetypes/{gp,co,mo}.html
// Snapshot: 2026-11-27. These are resource sizes, not hardware/performance emulation.
pub struct InstanceType {
    pub name: &'static str,
    pub cpus: u16,
    pub memory: u64,
    pub threads: u16,
    pub interfaces: u16,
    pub ipv4: u16,
    pub valid_cores: &'static [u16],
}

impl InstanceType {
    pub fn manufacturer(&self) -> &'static str {
        if self.name.split('.').next().unwrap().ends_with('a') {
            "amd"
        } else {
            "intel"
        }
    }

    pub fn supports_prefix_delegation(&self) -> bool {
        // T2 is the only non-Nitro family in this catalog.
        !self.name.starts_with("t2.")
    }

    pub fn burstable(&self) -> bool {
        self.name.starts_with('t')
    }

    pub fn cores(&self) -> u16 {
        self.cpus / self.threads
    }

    pub fn valid_threads(&self) -> &'static [u16] {
        if self.threads == 1 { &[1] } else { &[1, 2] }
    }

    pub fn accepts(&self, cores: u64, threads: u64) -> bool {
        self.valid_cores
            .iter()
            .any(|value| u64::from(*value) == cores)
            && self
                .valid_threads()
                .iter()
                .any(|value| u64::from(*value) == threads)
    }
}

pub fn get(name: &str) -> Option<&'static InstanceType> {
    TYPES.iter().find(|kind| kind.name == name)
}

#[rustfmt::skip]
pub const TYPES: &[InstanceType] = &[
    InstanceType { name: "c5.12xlarge", cpus: 48, memory: 98304, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "c5.18xlarge", cpus: 72, memory: 147456, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36] },
    InstanceType { name: "c5.24xlarge", cpus: 96, memory: 196608, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "c5.2xlarge", cpus: 8, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "c5.4xlarge", cpus: 16, memory: 32768, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "c5.9xlarge", cpus: 36, memory: 73728, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18] },
    InstanceType { name: "c5.large", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "c5.xlarge", cpus: 4, memory: 8192, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "c5a.12xlarge", cpus: 48, memory: 98304, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 8, 12, 16, 20, 24] },
    InstanceType { name: "c5a.16xlarge", cpus: 64, memory: 131072, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[1, 2, 3, 4, 8, 12, 16, 20, 24, 28, 32] },
    InstanceType { name: "c5a.24xlarge", cpus: 96, memory: 196608, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[1, 2, 3, 4, 8, 12, 16, 20, 24, 28, 32, 36, 40, 44, 48] },
    InstanceType { name: "c5a.2xlarge", cpus: 8, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2, 3, 4] },
    InstanceType { name: "c5a.4xlarge", cpus: 16, memory: 32768, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 8] },
    InstanceType { name: "c5a.8xlarge", cpus: 32, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 8, 12, 16] },
    InstanceType { name: "c5a.large", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "c5a.xlarge", cpus: 4, memory: 8192, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "c6a.12xlarge", cpus: 48, memory: 98304, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8, 16, 24] },
    InstanceType { name: "c6a.16xlarge", cpus: 64, memory: 131072, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32] },
    InstanceType { name: "c6a.24xlarge", cpus: 96, memory: 196608, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32, 48] },
    InstanceType { name: "c6a.2xlarge", cpus: 8, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2, 3, 4] },
    InstanceType { name: "c6a.32xlarge", cpus: 128, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64] },
    InstanceType { name: "c6a.48xlarge", cpus: 192, memory: 393216, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64, 96] },
    InstanceType { name: "c6a.4xlarge", cpus: 16, memory: 32768, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8] },
    InstanceType { name: "c6a.8xlarge", cpus: 32, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "c6a.large", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "c6a.xlarge", cpus: 4, memory: 8192, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "c6i.12xlarge", cpus: 48, memory: 98304, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "c6i.16xlarge", cpus: 64, memory: 131072, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "c6i.24xlarge", cpus: 96, memory: 196608, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "c6i.2xlarge", cpus: 8, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "c6i.32xlarge", cpus: 128, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48, 50, 52, 54, 56, 58, 60, 62, 64] },
    InstanceType { name: "c6i.4xlarge", cpus: 16, memory: 32768, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "c6i.8xlarge", cpus: 32, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "c6i.large", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "c6i.xlarge", cpus: 4, memory: 8192, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "m5.12xlarge", cpus: 48, memory: 196608, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "m5.16xlarge", cpus: 64, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "m5.24xlarge", cpus: 96, memory: 393216, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "m5.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "m5.4xlarge", cpus: 16, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "m5.8xlarge", cpus: 32, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "m5.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "m5.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "m5a.12xlarge", cpus: 48, memory: 196608, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[6, 12, 18, 24] },
    InstanceType { name: "m5a.16xlarge", cpus: 64, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "m5a.24xlarge", cpus: 96, memory: 393216, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[12, 18, 24, 36, 48] },
    InstanceType { name: "m5a.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "m5a.4xlarge", cpus: 16, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "m5a.8xlarge", cpus: 32, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "m5a.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "m5a.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "m6a.12xlarge", cpus: 48, memory: 196608, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8, 16, 24] },
    InstanceType { name: "m6a.16xlarge", cpus: 64, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32] },
    InstanceType { name: "m6a.24xlarge", cpus: 96, memory: 393216, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32, 48] },
    InstanceType { name: "m6a.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2, 3, 4] },
    InstanceType { name: "m6a.32xlarge", cpus: 128, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64] },
    InstanceType { name: "m6a.48xlarge", cpus: 192, memory: 786432, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64, 96] },
    InstanceType { name: "m6a.4xlarge", cpus: 16, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8] },
    InstanceType { name: "m6a.8xlarge", cpus: 32, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "m6a.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "m6a.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "m6i.12xlarge", cpus: 48, memory: 196608, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "m6i.16xlarge", cpus: 64, memory: 262144, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "m6i.24xlarge", cpus: 96, memory: 393216, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "m6i.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "m6i.32xlarge", cpus: 128, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48, 50, 52, 54, 56, 58, 60, 62, 64] },
    InstanceType { name: "m6i.4xlarge", cpus: 16, memory: 65536, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "m6i.8xlarge", cpus: 32, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "m6i.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "m6i.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "r5.12xlarge", cpus: 48, memory: 393216, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "r5.16xlarge", cpus: 64, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "r5.24xlarge", cpus: 96, memory: 786432, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "r5.2xlarge", cpus: 8, memory: 65536, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "r5.4xlarge", cpus: 16, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "r5.8xlarge", cpus: 32, memory: 262144, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "r5.large", cpus: 2, memory: 16384, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "r5.xlarge", cpus: 4, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "r5a.12xlarge", cpus: 48, memory: 393216, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[6, 12, 18, 24] },
    InstanceType { name: "r5a.16xlarge", cpus: 64, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "r5a.24xlarge", cpus: 96, memory: 786432, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[12, 18, 24, 36, 48] },
    InstanceType { name: "r5a.2xlarge", cpus: 8, memory: 65536, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "r5a.4xlarge", cpus: 16, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "r5a.8xlarge", cpus: 32, memory: 262144, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "r5a.large", cpus: 2, memory: 16384, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "r5a.xlarge", cpus: 4, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "r6a.12xlarge", cpus: 48, memory: 393216, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8, 16, 24] },
    InstanceType { name: "r6a.16xlarge", cpus: 64, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32] },
    InstanceType { name: "r6a.24xlarge", cpus: 96, memory: 786432, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[4, 6, 8, 10, 12, 14, 16, 32, 48] },
    InstanceType { name: "r6a.2xlarge", cpus: 8, memory: 65536, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2, 3, 4] },
    InstanceType { name: "r6a.32xlarge", cpus: 128, memory: 1048576, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64] },
    InstanceType { name: "r6a.48xlarge", cpus: 192, memory: 1572864, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[8, 12, 16, 20, 24, 28, 32, 64, 96] },
    InstanceType { name: "r6a.4xlarge", cpus: 16, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[1, 2, 3, 4, 5, 6, 7, 8] },
    InstanceType { name: "r6a.8xlarge", cpus: 32, memory: 262144, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "r6a.large", cpus: 2, memory: 16384, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "r6a.xlarge", cpus: 4, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "r6i.12xlarge", cpus: 48, memory: 393216, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24] },
    InstanceType { name: "r6i.16xlarge", cpus: 64, memory: 524288, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32] },
    InstanceType { name: "r6i.24xlarge", cpus: 96, memory: 786432, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48] },
    InstanceType { name: "r6i.2xlarge", cpus: 8, memory: 65536, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "r6i.32xlarge", cpus: 128, memory: 1048576, threads: 2, interfaces: 15, ipv4: 50, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30, 32, 34, 36, 38, 40, 42, 44, 46, 48, 50, 52, 54, 56, 58, 60, 62, 64] },
    InstanceType { name: "r6i.4xlarge", cpus: 16, memory: 131072, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8] },
    InstanceType { name: "r6i.8xlarge", cpus: 32, memory: 262144, threads: 2, interfaces: 8, ipv4: 30, valid_cores: &[2, 4, 6, 8, 10, 12, 14, 16] },
    InstanceType { name: "r6i.large", cpus: 2, memory: 16384, threads: 2, interfaces: 3, ipv4: 10, valid_cores: &[1] },
    InstanceType { name: "r6i.xlarge", cpus: 4, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[1, 2] },
    InstanceType { name: "t2.2xlarge", cpus: 8, memory: 32768, threads: 1, interfaces: 3, ipv4: 15, valid_cores: &[8] },
    InstanceType { name: "t2.large", cpus: 2, memory: 8192, threads: 1, interfaces: 3, ipv4: 12, valid_cores: &[2] },
    InstanceType { name: "t2.medium", cpus: 2, memory: 4096, threads: 1, interfaces: 3, ipv4: 6, valid_cores: &[2] },
    InstanceType { name: "t2.micro", cpus: 1, memory: 1024, threads: 1, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t2.nano", cpus: 1, memory: 512, threads: 1, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t2.small", cpus: 1, memory: 2048, threads: 1, interfaces: 3, ipv4: 4, valid_cores: &[1] },
    InstanceType { name: "t2.xlarge", cpus: 4, memory: 16384, threads: 1, interfaces: 3, ipv4: 15, valid_cores: &[4] },
    InstanceType { name: "t3.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "t3.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 12, valid_cores: &[1] },
    InstanceType { name: "t3.medium", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 6, valid_cores: &[1] },
    InstanceType { name: "t3.micro", cpus: 2, memory: 1024, threads: 2, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t3.nano", cpus: 2, memory: 512, threads: 2, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t3.small", cpus: 2, memory: 2048, threads: 2, interfaces: 3, ipv4: 4, valid_cores: &[1] },
    InstanceType { name: "t3.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
    InstanceType { name: "t3a.2xlarge", cpus: 8, memory: 32768, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2, 4] },
    InstanceType { name: "t3a.large", cpus: 2, memory: 8192, threads: 2, interfaces: 3, ipv4: 12, valid_cores: &[1] },
    InstanceType { name: "t3a.medium", cpus: 2, memory: 4096, threads: 2, interfaces: 3, ipv4: 6, valid_cores: &[1] },
    InstanceType { name: "t3a.micro", cpus: 2, memory: 1024, threads: 2, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t3a.nano", cpus: 2, memory: 512, threads: 2, interfaces: 2, ipv4: 2, valid_cores: &[1] },
    InstanceType { name: "t3a.small", cpus: 2, memory: 2048, threads: 2, interfaces: 2, ipv4: 4, valid_cores: &[1] },
    InstanceType { name: "t3a.xlarge", cpus: 4, memory: 16384, threads: 2, interfaces: 4, ipv4: 15, valid_cores: &[2] },
];

/// Parse EC2 Query CPU options. Templates can defer per-type validation until launch.
pub fn options(
    current: &super::Value,
    input: &super::Value,
    prefix: &str,
    kind: Option<&InstanceType>,
) -> Result<super::Value, super::Error> {
    use super::{Error, Value, invalid, json};
    if !prefix.is_empty() {
        for key in input.as_object().into_iter().flatten().map(|(key, _)| key) {
            if let Some(field) = key.strip_prefix(prefix)
                && !matches!(
                    field,
                    "CoreCount" | "ThreadsPerCore" | "AmdSevSnp" | "NestedVirtualization"
                )
            {
                return Err(Error::unsupported(&format!("CPU option {field}")));
            }
        }
    }
    let mut result = if current.is_object() {
        current.clone()
    } else {
        json!({})
    };
    for (request, response) in [
        ("AmdSevSnp", "amdSevSnp"),
        ("NestedVirtualization", "nestedVirtualization"),
    ] {
        if let Some(value) = input.get(format!("{prefix}{request}")) {
            match value.as_str() {
                Some("disabled") => result[response] = value.clone(),
                Some("enabled") => return Err(Error::unsupported(request)),
                _ => return Err(invalid(&format!("Invalid {request}"))),
            }
        }
    }
    let core = input.get(format!("{prefix}CoreCount"));
    let thread = input.get(format!("{prefix}ThreadsPerCore"));
    if core.is_some() != thread.is_some() {
        return Err(Error::new(
            "InvalidParameterCombination",
            "CoreCount and ThreadsPerCore must be supplied together",
        ));
    }
    if let (Some(core), Some(thread)) = (core, thread) {
        let number = |value: &Value| {
            value
                .as_str()
                .and_then(|v| v.parse::<u16>().ok())
                .filter(|v| *v > 0)
                .ok_or_else(|| invalid("CPU counts must be positive integers"))
        };
        let core = number(core)?;
        let thread = number(thread)?;
        if !matches!(thread, 1 | 2) {
            return Err(invalid("ThreadsPerCore must be 1 or 2"));
        }
        result["coreCount"] = json!(core);
        result["threadsPerCore"] = json!(thread);
    }
    if let Some(kind) = kind {
        if result.get("coreCount").is_none() {
            result["coreCount"] = json!(kind.cores());
        }
        if result.get("threadsPerCore").is_none() {
            result["threadsPerCore"] = json!(kind.threads);
        }
        if !kind.accepts(
            result["coreCount"].as_u64().unwrap_or(0),
            result["threadsPerCore"].as_u64().unwrap_or(0),
        ) {
            return Err(invalid(
                "CPU options are not supported by this instance type",
            ));
        }
    }
    Ok(result)
}
