package com.unbrikd.spbcheck.interop;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

/** Settings for the edge and host commands, read from SPB_* environment variables. */
record Config(String url, String username, String password, String group, String node, List<String> devices,
		String primaryHost, String hostId, boolean aliases, long periodMs, long runSeconds, String writes) {

	static Config fromEnv() {
		Map<String, String> env = System.getenv();
		String devices = env.getOrDefault("SPB_DEVICES", "D1");
		return new Config(env.getOrDefault("SPB_URL", "tcp://127.0.0.1:1883"), env.get("SPB_USERNAME"),
				env.get("SPB_PASSWORD"), env.getOrDefault("SPB_GROUP", "G1"), env.getOrDefault("SPB_NODE", "E1"),
				devices.isEmpty() ? List.of() : Arrays.asList(devices.split(",")), blank(env.get("SPB_PRIMARY_HOST")),
				env.getOrDefault("SPB_HOST_ID", "tahu-host"),
				Boolean.parseBoolean(env.getOrDefault("SPB_ALIASES", "true")),
				Long.parseLong(env.getOrDefault("SPB_PERIOD_MS", "500")),
				Long.parseLong(env.getOrDefault("SPB_RUN_SECONDS", "30")), blank(env.get("SPB_WRITES")));
	}

	private static String blank(String value) {
		return value == null || value.isEmpty() ? null : value;
	}
}
