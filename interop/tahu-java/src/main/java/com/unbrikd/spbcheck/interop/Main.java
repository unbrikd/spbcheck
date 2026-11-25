package com.unbrikd.spbcheck.interop;

import java.util.Arrays;

/**
 * Runs released Eclipse Tahu (pinned in pom.xml) against spbcheck.
 *
 * <pre>
 * decode [--datatypes FILE] FILE...   decode payloads with Tahu, print one JSON line per file
 * encode IN_DIR OUT_DIR   encode every spbcheck golden *.json with Tahu into OUT_DIR/*.bin
 * edge                    run a Tahu EdgeClient Edge Node (settings from SPB_* environment)
 * host                    run a Tahu HostApplication (settings from SPB_* environment; SPB_WRITES, a JSON
 *                         array of {"after_ms", "topic", "payload"}, are commands it sends after starting)
 * </pre>
 */
public final class Main {

	private Main() {
	}

	public static void main(String[] args) throws Exception {
		if (args.length == 0) {
			usage();
		}
		String[] rest = Arrays.copyOfRange(args, 1, args.length);
		switch (args[0]) {
			case "decode" -> Golden.decode(rest);
			case "encode" -> {
				if (rest.length != 2) {
					usage();
				}
				Golden.encode(java.nio.file.Path.of(rest[0]), java.nio.file.Path.of(rest[1]));
			}
			case "edge" -> EdgeNode.run(Config.fromEnv());
			case "host" -> Host.run(Config.fromEnv());
			default -> usage();
		}
	}

	private static void usage() {
		System.err.println("usage: tahu-interop decode [--datatypes FILE] FILE... | encode IN OUT | edge | host");
		System.exit(2);
	}
}
