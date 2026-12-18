fn main() -> std::process::ExitCode {
    if let Err(e) = objelith::main() {
        eprintln!("objelith: {e}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}
