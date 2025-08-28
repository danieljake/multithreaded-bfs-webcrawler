use std::process::Command;

#[test]
fn entrypoint_with_invalid_start_url_returns_error() {
    let binary = option_env!("CARGO_BIN_EXE_bfs-webcrawler")
        .expect("integration environment should expose CARGO_BIN_EXE_bfs-webcrawler");
    let status = Command::new(binary).arg("mailto:invalid").status().unwrap();

    assert_eq!(status.code(), Some(1));
}

#[test]
fn entrypoint_with_missing_args_exits_with_parse_error() {
    let binary = option_env!("CARGO_BIN_EXE_bfs-webcrawler")
        .expect("integration environment should expose CARGO_BIN_EXE_bfs-webcrawler");
    let status = Command::new(binary).status().unwrap();

    assert_eq!(status.code(), Some(2));
}
