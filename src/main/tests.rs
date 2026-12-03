use super::*;

#[test]
fn fixed_port_is_rejected_instead_of_reusing_a_previous_session_endpoint() {
    for value in ["0", "45101", "65535"] {
        let result = parse_args_from(["--port", value].map(str::to_owned));
        assert!(matches!(result, Err(reason) if reason.contains("endpoint")));
    }
    assert!(!HELP.contains("--port"));
}

#[test]
fn boom_is_opt_in_and_hidden_from_help() {
    assert!(!parse_args_from(Vec::new()).unwrap().unwrap().boom);
    let args = parse_args_from(["--boom"].map(str::to_owned))
        .unwrap()
        .unwrap();
    assert!(args.boom && args.animations);
    assert!(!HELP.contains("--boom"));
}

#[test]
fn no_animations_takes_priority_over_boom_regardless_of_order() {
    for flags in [["--boom", "--no-animations"], ["--no-animations", "--boom"]] {
        let args = parse_args_from(flags.map(str::to_owned)).unwrap().unwrap();
        assert!(args.boom);
        assert!(!args.animations);
    }
}

#[test]
fn animations_are_enabled_by_default() {
    assert!(parse_args_from(Vec::new()).unwrap().unwrap().animations);
}

#[test]
fn no_animations_can_be_combined_with_other_options() {
    let args = [
        "--no-animations",
        "--name",
        "Игрок",
        "--no-server",
        "--no-multicast",
    ];
    let args = parse_args_from(args.map(str::to_owned)).unwrap().unwrap();
    assert!(!args.animations && !args.multicast && args.server.is_none());
    assert_eq!(args.name, "Игрок");
}

#[test]
fn direction_is_opt_in_and_compatible_with_animation_options() {
    assert!(!parse_args_from(Vec::new()).unwrap().unwrap().direction);
    for flags in [
        ["--direction", "--no-animations"],
        ["--no-animations", "--direction"],
    ] {
        let args = parse_args_from(flags.map(str::to_owned)).unwrap().unwrap();
        assert!(args.direction);
        assert!(!args.animations);
    }
    let args = parse_args_from(["--direction"].map(str::to_owned))
        .unwrap()
        .unwrap();
    assert!(args.direction && args.animations);
    assert!(HELP.contains("--direction"));
}

#[test]
fn help_accepts_no_animations_without_starting_the_game() {
    assert!(
        parse_args_from(["--no-animations", "--help"].map(str::to_owned))
            .unwrap()
            .is_none()
    );
    assert!(HELP.contains("--no-animations"));
}
