use std::process::Command;

#[test]
fn missing_guest_id_value_identifies_the_option() {
    for flag in ["--uid", "--gid"] {
        let output = Command::new(env!("CARGO_BIN_EXE_mcpfs-virtiofs"))
            .args(["--guest-helper", "/usr/bin/mcpfs", flag])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(
            String::from_utf8(output.stderr)
                .unwrap()
                .contains(&format!("{flag} requires a numeric ID"))
        );
    }
}
