# Brokers

Choose a broker in one of two ways:
- `--broker mqtt[s]://host[:port]`, with `--username` and `--password-env VAR`;
- `--profile NAME`, from `brokers.toml` (copy `brokers.example.toml`; it is git-ignored) or the file in `SPBCHECK_BROKERS`. A profile can set `ca_file`.

On a shared broker, give each run its own group id so runs don't mix.
