"""Registry of spbcheck violation codes and the Sparkplug 3.0 requirements each one checks.

Every `Violation` the tracker reports uses a code from `CODES`, and its severity
comes from here: `error` for MUST / MUST NOT, `warning` for SHOULD / SHOULD NOT and
for observations that are suspicious but allowed. `spbcheck.spec` builds the
coverage report from the `requirements` listed here (tck-ids from
`spec/sparkplug-3.0.0-requirements.json`). A test fails if a code is used but not
registered, registered but unused, or names an unknown requirement. Plugins add
their own codes with `register`.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class Severity(StrEnum):
    ERROR = "error"
    WARNING = "warning"


@dataclass(frozen=True)
class CodeSpec:
    severity: Severity
    summary: str
    requirements: tuple[str, ...]


def _ids(*names: str) -> tuple[str, ...]:
    return tuple(f"tck-id-{name}" for name in names)


E, W = Severity.ERROR, Severity.WARNING

CODES: dict[str, CodeSpec] = {
    # -- topics ---------------------------------------------------------------
    "topic-invalid": CodeSpec(
        E,
        "Topic is not a valid spBv1.0 topic (namespace, levels, message type, ids).",
        _ids(
            "topic-structure",
            "topic-structure-namespace-a",
            "topic-structure-namespace-valid-group-id",
            "topic-structure-namespace-valid-edge-node-id",
            "topic-structure-namespace-valid-device-id",
            "topic-structure-namespace-device-id-associated-message-types",
            "topic-structure-namespace-device-id-non-associated-message-types",
            "intro-group-id-chars",
            "intro-edge-node-id-chars",
            "intro-device-id-chars",
            "intro-group-id-string",
            "intro-edge-node-id-string",
            "intro-device-id-string",
            "topics-nbirth-topic",
            "topics-ndata-topic",
            "topics-ndeath-topic",
            "topics-ncmd-topic",
            "topics-dbirth-topic",
            "topics-ddata-topic",
            "topics-ddeath-topic",
            "topics-dcmd-topic",
            "message-flow-edge-node-birth-publish-nbirth-topic",
            "message-flow-device-birth-publish-dbirth-topic",
            "host-topic-phid-birth-topic",
            "host-topic-phid-death-topic",
            "operational-behavior-host-application-connect-birth-topic",
            "operational-behavior-host-application-death-topic",
        ),
    ),
    "id-case-collision": CodeSpec(
        W,
        "Two group, node or device ids differ only by case.",
        _ids("case-sensitivity-sparkplug-ids"),
    ),
    # -- payload encoding -----------------------------------------------------
    "payload-invalid": CodeSpec(
        E,
        "Payload is not a valid Sparkplug B protobuf (bad datatype, value field, "
        "property arrays, missing value without is_null).",
        _ids(
            "message-flow-edge-node-birth-publish-nbirth-payload",
            "message-flow-device-birth-publish-dbirth-payload",
            "payloads-metric-datatype-value-type",
            "payloads-metric-datatype-value",
            "payloads-propertyset-keys-array-size",
            "payloads-propertyset-values-array-size",
            "payloads-dataset-column-size",
            "payloads-dataset-column-num-headers",
            "payloads-dataset-types-def",
            "payloads-dataset-types-num",
            "payloads-dataset-types-type",
            "payloads-dataset-types-value",
            "payloads-dataset-parameter-type-req",
            "payloads-template-dataset-value",
            "payloads-template-is-definition",
            "payloads-template-is-definition-definition",
            "payloads-template-is-definition-instance",
            "payloads-template-definition-is-definition",
            "payloads-template-definition-ref",
            "payloads-template-instance-is-definition",
            "payloads-template-instance-ref",
            "payloads-template-version",
            "payloads-template-ref-definition",
            "payloads-template-ref-instance",
            "payloads-template-parameter-name-required",
            "payloads-template-parameter-name-type",
            "payloads-template-parameter-value-type",
            "payloads-template-parameter-type-value",
            "payloads-template-parameter-type-req",
            "payloads-template-parameter-value",
            "payloads-metric-propertyvalue-type-type",
            "operational-behavior-data-publish-nbirth-values",
            "operational-behavior-data-publish-dbirth-values",
        ),
    ),
    "template-invalid": CodeSpec(
        E,
        "Template definition outside NBIRTH or instance inconsistent with its definition.",
        _ids(
            "topics-nbirth-templates",
            "payloads-template-definition-nbirth-only",
            "payloads-template-definition-members",
            "payloads-template-definition-nbirth",
            "payloads-template-definition-parameters",
            "payloads-template-instance-members",
            "payloads-template-instance-members-birth",
        ),
    ),
    "payload-over-limit": CodeSpec(
        W,
        "Valid Sparkplug, but over the decode limits given with `--limits` (frame, metric "
        "count, properties, nesting, value or name size).",
        (),
    ),
    # -- MQTT flags -----------------------------------------------------------
    "retained": CodeSpec(
        E,
        "A Sparkplug message other than STATE was published retained.",
        _ids(
            "topics-nbirth-mqtt",
            "topics-ndata-mqtt",
            "topics-dbirth-mqtt",
            "topics-ddata-mqtt",
            "topics-ddeath-mqtt",
            "topics-ncmd-mqtt",
            "topics-dcmd-mqtt",
            "message-flow-edge-node-birth-publish-nbirth-retained",
            "message-flow-device-birth-publish-dbirth-retained",
            "payloads-nbirth-retain",
            "payloads-dbirth-retain",
            "payloads-ndata-retain",
            "payloads-ddata-retain",
            "payloads-ncmd-retain",
            "payloads-dcmd-retain",
        ),
    ),
    "qos-nonzero": CodeSpec(
        E,
        "A birth, data, DDEATH or command message was published with QoS > 0.",
        _ids(
            "topics-nbirth-mqtt",
            "topics-ndata-mqtt",
            "topics-dbirth-mqtt",
            "topics-ddata-mqtt",
            "topics-ddeath-mqtt",
            "topics-ncmd-mqtt",
            "topics-dcmd-mqtt",
            "message-flow-edge-node-birth-publish-nbirth-qos",
            "message-flow-device-birth-publish-dbirth-qos",
            "payloads-nbirth-qos",
            "payloads-dbirth-qos",
            "payloads-ndata-qos",
            "payloads-ddata-qos",
            "payloads-ncmd-qos",
            "payloads-dcmd-qos",
        ),
    ),
    # -- seq ------------------------------------------------------------------
    "seq-missing": CodeSpec(
        E,
        "A message that needs seq has none, or seq is outside 0..255.",
        _ids(
            "payloads-sequence-num-always-included",
            "payloads-sequence-num-req-nbirth",
            "payloads-nbirth-seq",
            "message-flow-edge-node-birth-publish-nbirth-payload-seq",
            "message-flow-device-birth-publish-dbirth-payload-seq",
            "payloads-dbirth-seq",
            "payloads-ndata-seq",
            "payloads-ddata-seq",
            "payloads-ddeath-seq",
            "payloads-ddeath-seq-number",
        ),
    ),
    "nbirth-seq-nonzero": CodeSpec(E, "NBIRTH seq is not 0.", _ids("topics-nbirth-seq-num")),
    "seq-gap": CodeSpec(
        E,
        "seq is not one more (mod 256) than the previous message of the Edge Node.",
        _ids(
            "payloads-sequence-num-incrementing",
            "topics-ndata-seq-num",
            "topics-dbirth-seq",
            "topics-ddata-seq-num",
            "topics-ddeath-seq-num",
            "payloads-dbirth-seq-inc",
            "payloads-ndata-seq-inc",
            "payloads-ddata-seq-inc",
            "payloads-ddeath-seq-inc",
        ),
    ),
    "seq-unexpected": CodeSpec(
        E,
        "NDEATH, NCMD or DCMD carries a seq.",
        _ids("topics-ndeath-seq", "payloads-ndeath-seq", "payloads-ncmd-seq", "payloads-dcmd-seq"),
    ),
    # -- timestamps -----------------------------------------------------------
    "timestamp-missing": CodeSpec(
        E,
        "Payload timestamp missing on a birth, data, DDEATH or command.",
        _ids(
            "topics-nbirth-timestamp",
            "topics-ndata-timestamp",
            "topics-dbirth-timestamp",
            "topics-ddata-timestamp",
            "topics-ncmd-timestamp",
            "topics-dcmd-timestamp",
            "payloads-nbirth-timestamp",
            "payloads-dbirth-timestamp",
            "payloads-ndata-timestamp",
            "payloads-ddata-timestamp",
            "payloads-ddeath-timestamp",
            "payloads-ncmd-timestamp",
            "payloads-dcmd-timestamp",
        ),
    ),
    "metric-timestamp-missing": CodeSpec(
        E,
        "A metric in NBIRTH, DBIRTH, NDATA or DDATA has no timestamp.",
        _ids("payloads-name-birth-data-requirement"),
    ),
    "metric-order": CodeSpec(
        E,
        "Non-historical metric timestamps go backwards within one birth or data payload.",
        _ids(
            "operational-behavior-data-publish-nbirth-order",
            "operational-behavior-data-publish-dbirth-order",
        ),
    ),
    # -- births ---------------------------------------------------------------
    "nbirth-bdseq-missing": CodeSpec(
        E,
        "NBIRTH has no bdSeq metric of type Int64.",
        _ids(
            "topics-nbirth-bdseq-included",
            "payloads-nbirth-bdseq",
            "message-flow-edge-node-birth-publish-nbirth-payload-bdSeq",
        ),
    ),
    "bdseq-reused": CodeSpec(
        E,
        "NBIRTH after an NDEATH reuses the bdSeq of the dead session (a new CONNECT must "
        "increment it).",
        _ids("topics-nbirth-bdseq-increment"),
    ),
    "bdseq-not-next": CodeSpec(
        W,
        "NBIRTH after an NDEATH has a bdSeq other than the last death's plus one. A Host "
        "cannot see a CONNECT that never reached NBIRTH and ended without a Will, so only "
        "the MQTT tap can call it an error.",
        (),
    ),
    "nbirth-rebirth-missing": CodeSpec(
        E,
        "NBIRTH lacks 'Node Control/Rebirth' as Boolean false.",
        _ids(
            "topics-nbirth-rebirth-metric",
            "payloads-nbirth-rebirth-req",
            "operational-behavior-data-commands-rebirth-name",
            "operational-behavior-data-commands-rebirth-datatype",
            "operational-behavior-data-commands-rebirth-value",
        ),
    ),
    "rebirth-alias": CodeSpec(
        E,
        "'Node Control/Rebirth' has an alias in the NBIRTH.",
        _ids("operational-behavior-data-commands-rebirth-name-aliases"),
    ),
    "birth-metric-unnamed": CodeSpec(
        E,
        "A birth metric has no name.",
        _ids("topics-nbirth-metrics", "topics-dbirth-metrics", "payloads-alias-birth-requirement"),
    ),
    "birth-datatype-missing": CodeSpec(
        E,
        "A birth metric has no datatype.",
        _ids("topics-nbirth-metrics", "topics-dbirth-metrics", "payloads-metric-datatype-req"),
    ),
    "birth-alias-missing": CodeSpec(
        E,
        "The Edge Node uses aliases, but a birth metric has none.",
        _ids("payloads-alias-birth-requirement"),
    ),
    "birth-name-duplicate": CodeSpec(
        E,
        "A metric name appears twice in one birth.",
        _ids("topics-nbirth-metrics", "topics-dbirth-metrics"),
    ),
    "metric-name-case-duplicate": CodeSpec(
        W,
        "Two metric names of one Edge Node differ only by case.",
        _ids("case-sensitivity-metric-names"),
    ),
    "alias-duplicate": CodeSpec(
        E,
        "An alias is used twice across the Edge Node and its devices.",
        _ids("payloads-alias-uniqueness"),
    ),
    "dbirth-node-offline": CodeSpec(
        E,
        "DBIRTH without a live NBIRTH in this session.",
        _ids(
            "message-flow-device-birth-publish-nbirth-wait",
            "message-flow-device-birth-publish-dbirth-match-edge-node-topic",
        ),
    ),
    "dbirth-after-data": CodeSpec(
        E,
        "A device's first DBIRTH of the session arrived after DDATA for that device.",
        _ids("payloads-dbirth-order", "payloads-ndata-order", "payloads-ddata-order"),
    ),
    "property-type-invalid": CodeSpec(
        E,
        "A property value has no type or a type that is not a basic or PropertySet type.",
        _ids(
            "payloads-metric-propertyvalue-type-value",
            "payloads-metric-propertyvalue-type-req",
        ),
    ),
    "quality-invalid": CodeSpec(
        E,
        "The 'Quality' property is not Int32 with value 0, 192 or 500.",
        _ids("payloads-propertyset-quality-value-type", "payloads-propertyset-quality-value-value"),
    ),
    # -- deaths ---------------------------------------------------------------
    "ndeath-bdseq-missing": CodeSpec(
        E, "NDEATH has no bdSeq.", _ids("payloads-ndeath-bdseq", "topics-ndeath-payload")
    ),
    "ndeath-extra-metrics": CodeSpec(
        E, "NDEATH carries metrics other than bdSeq.", _ids("topics-ndeath-payload")
    ),
    "ndeath-stale": CodeSpec(
        W,
        "NDEATH bdSeq differs from the current NBIRTH (an old Will); a Host ignores it.",
        _ids("payloads-ndeath-bdseq"),
    ),
    "ddeath-unknown-device": CodeSpec(W, "DDEATH for a device that is not online.", ()),
    # -- data -----------------------------------------------------------------
    "data-node-offline": CodeSpec(
        E,
        "NDATA or DDATA without a live NBIRTH.",
        _ids("payloads-ndata-order", "payloads-ddata-order"),
    ),
    "data-device-offline": CodeSpec(
        E, "DDATA before the device's DBIRTH or after its DDEATH.", _ids("payloads-ddata-order")
    ),
    "metric-unknown": CodeSpec(
        E,
        "NDATA/DDATA metric is not in the birth.",
        _ids(
            "topics-nbirth-metric-reqs",
            "topics-dbirth-metric-reqs",
            "operational-behavior-data-publish-nbirth",
            "operational-behavior-data-publish-dbirth",
            "topics-ndata-payload",
            "topics-ddata-payload",
        ),
    ),
    "metric-datatype-mismatch": CodeSpec(
        E,
        "A metric's datatype differs from its birth.",
        _ids("payloads-metric-datatype-value"),
    ),
    "metric-unnamed": CodeSpec(
        E,
        "A data or command metric has neither a name nor an alias.",
        _ids("payloads-name-requirement"),
    ),
    "alias-name-in-data": CodeSpec(
        E,
        "The Edge Node uses aliases, but a DATA or CMD metric carries its name.",
        _ids("payloads-alias-data-cmd-requirement"),
    ),
    "data-datatype-present": CodeSpec(
        W,
        "A DATA or CMD metric carries a datatype.",
        _ids("payloads-metric-datatype-not-req"),
    ),
    "data-empty": CodeSpec(
        W,
        "NDATA or DDATA carries no metrics.",
        _ids("topics-ndata-payload", "topics-ddata-payload"),
    ),
    # -- commands -------------------------------------------------------------
    "command-unknown-device": CodeSpec(W, "DCMD to a device without a DBIRTH.", ()),
    "command-empty": CodeSpec(
        E, "NCMD or DCMD carries no metrics.", _ids("topics-ncmd-payload", "topics-dcmd-payload")
    ),
    "command-metric-unknown": CodeSpec(
        W,
        "A command writes a metric that is not in the birth.",
        _ids(
            "operational-behavior-data-commands-ncmd-metric-name",
            "operational-behavior-data-commands-dcmd-metric-name",
        ),
    ),
    "command-datatype-mismatch": CodeSpec(
        E,
        "A command value does not fit the metric's birth datatype.",
        _ids(
            "operational-behavior-data-commands-ncmd-metric-value",
            "operational-behavior-data-commands-dcmd-metric-value",
        ),
    ),
    "rebirth-command-invalid": CodeSpec(
        E,
        "A rebirth request is not an NCMD with 'Node Control/Rebirth' Boolean true.",
        _ids(
            "operational-behavior-data-commands-ncmd-rebirth-verb",
            "operational-behavior-data-commands-ncmd-rebirth-name",
            "operational-behavior-data-commands-ncmd-rebirth-value",
        ),
    ),
    # -- connection level (seen by the MQTT tap) --------------------------------
    "will-missing": CodeSpec(
        E,
        "An Edge Node or Host connected without a Will.",
        _ids(
            "message-flow-edge-node-birth-publish-will-message",
            "payloads-ndeath-will-message",
            "host-topic-phid-death-required",
            "operational-behavior-host-application-connect-will",
            "payloads-state-will-message",
        ),
    ),
    "will-topic-invalid": CodeSpec(
        E,
        "The Will topic is not spBv1.0/<group>/NDEATH/<node> or spBv1.0/STATE/<host>.",
        _ids(
            "message-flow-edge-node-birth-publish-will-message-topic",
            "operational-behavior-host-application-connect-will-topic",
            "payloads-state-will-message",
        ),
    ),
    "will-payload-invalid": CodeSpec(
        E,
        "NDEATH Will is not a Sparkplug payload with bdSeq Int64, or the STATE Will is not "
        '{"online": false, "timestamp": int}.',
        _ids(
            "message-flow-edge-node-birth-publish-will-message-payload",
            "operational-behavior-host-application-connect-will-payload",
            "payloads-state-will-message-payload",
        ),
    ),
    "will-qos": CodeSpec(
        E,
        "The Will QoS is not 1.",
        _ids(
            "message-flow-edge-node-birth-publish-will-message-qos",
            "payloads-ndeath-will-message-qos",
            "operational-behavior-host-application-connect-will-qos",
            "payloads-state-will-message-qos",
        ),
    ),
    "will-retain": CodeSpec(
        E,
        "The NDEATH Will is retained, or the STATE Will is not.",
        _ids(
            "message-flow-edge-node-birth-publish-will-message-will-retained",
            "payloads-ndeath-will-message-retain",
            "operational-behavior-host-application-connect-will-retained",
            "payloads-state-will-message-retain",
        ),
    ),
    "will-timestamp-not-current": CodeSpec(
        E,
        "The Host's STATE Will timestamp is not the current UTC time at CONNECT (60 s tolerance).",
        _ids("host-topic-phid-death-payload-timestamp-connect"),
    ),
    "clean-session": CodeSpec(
        E,
        "CONNECT without Clean Session (3.1.1), or without Clean Start and Session Expiry 0 (5.0).",
        _ids(
            "principles-persistence-clean-session-311",
            "principles-persistence-clean-session-50",
            "message-flow-phid-sparkplug-clean-session-311",
            "message-flow-phid-sparkplug-clean-session-50",
        ),
    ),
    "bdseq-not-incremented": CodeSpec(
        E,
        "The Will bdSeq is not one more (mod 256) than on the previous CONNECT of the Edge Node.",
        _ids("message-flow-edge-node-birth-publish-will-message-payload-bdSeq"),
    ),
    "nbirth-bdseq-will-mismatch": CodeSpec(
        E,
        "NBIRTH bdSeq differs from the Will bdSeq of the same CONNECT.",
        _ids(
            "topics-nbirth-bdseq-matching",
            "payloads-nbirth-bdseq-repeat",
            "operational-behavior-data-commands-rebirth-action-3",
        ),
    ),
    "publish-before-connack": CodeSpec(
        E,
        "A Sparkplug message was published before the broker accepted the session.",
        _ids("message-flow-edge-node-birth-publish-connect"),
    ),
    "birth-not-first": CodeSpec(
        E,
        "The first Sparkplug publish of a connection is not its NBIRTH or online STATE.",
        _ids(
            "principles-birth-certificates-order",
            "host-topic-phid-birth-message",
            "operational-behavior-host-application-connect-birth",
            "operational-behavior-primary-application-state-with-multiple-servers-state",
        ),
    ),
    "ncmd-subscribe-missing": CodeSpec(
        E,
        "NBIRTH without a QoS 1 subscription to the node's NCMD topic.",
        _ids("message-flow-edge-node-ncmd-subscribe"),
    ),
    "dcmd-subscribe-missing": CodeSpec(
        W,
        "DBIRTH without a QoS 1 subscription to the device's DCMD topic (required if the "
        "device is writable).",
        _ids("message-flow-device-dcmd-subscribe"),
    ),
    "host-subscribe-order": CodeSpec(
        E,
        "The Host published online STATE before subscribing to its own STATE topic and the "
        "spBv1.0 namespace.",
        _ids(
            "host-topic-phid-birth-sub-required",
            "host-topic-phid-birth-required",
            "message-flow-phid-sparkplug-subscription",
            "payloads-state-subscribe",
        ),
    ),
    "state-will-timestamp-mismatch": CodeSpec(
        E,
        "Online STATE timestamp differs from the Will of the same CONNECT.",
        _ids(
            "host-topic-phid-birth-payload-timestamp",
            "message-flow-phid-sparkplug-state-publish-payload-timestamp",
        ),
    ),
    "disconnect-without-death": CodeSpec(
        E,
        "DISCONNECT without first publishing NDEATH (Edge, MQTT 3.1.1) or offline STATE (Host).",
        _ids(
            "operational-behavior-edge-node-intentional-disconnect-ndeath",
            "payloads-ndeath-will-message-publisher-disconnect-mqtt311",
            "payloads-ndeath-will-message-publisher",
            "host-topic-phid-death-payload-timestamp-disconnect-clean",
            "operational-behavior-host-application-termination",
        ),
    ),
    "state-death-timestamp": CodeSpec(
        E,
        "A Host's offline STATE before DISCONNECT does not carry the current UTC time.",
        _ids("host-topic-phid-death-payload-timestamp-disconnect-clean"),
    ),
    "disconnect-without-will": CodeSpec(
        E,
        "MQTT 5 Edge Node DISCONNECT without reason 0x04 (Disconnect with Will Message).",
        _ids("payloads-ndeath-will-message-publisher-disconnect-mqtt50"),
    ),
    "descriptor-duplicate": CodeSpec(
        E,
        "Two live connections use the same group/edge node descriptor.",
        _ids(
            "intro-edge-node-id-uniqueness",
            "topic-structure-namespace-unique-edge-node-descriptor",
            "payloads-nbirth-edge-node-descriptor",
            "operational-behavior-primary-application-state-with-multiple-servers-single-server",
        ),
    ),
    "host-birth-missing": CodeSpec(
        E,
        "A Host connection ended without ever publishing its online STATE.",
        _ids(
            "conformance-primary-host",
            "intro-sparkplug-host-state",
            "components-ph-state",
            "message-flow-phid-sparkplug-state-publish",
            "payloads-state-birth",
        ),
    ),
    "edge-never-born": CodeSpec(
        W,
        "An Edge Node connection closed without publishing NBIRTH; repeated, it shows a "
        "client stuck in a connect, subscribe, disconnect loop.",
        (),
    ),
    "host-id-duplicate": CodeSpec(
        E,
        "Two live connections use the same Sparkplug host id.",
        _ids("operational-behavior-host-application-host-id"),
    ),
    # -- stream rules added with the behaviour probes ---------------------------
    "timestamp-not-utc": CodeSpec(
        E,
        "A payload timestamp is more than 10 minutes from the receive time, or a metric "
        "timestamp is more than 10 minutes in the future: not UTC epoch milliseconds.",
        _ids("payloads-timestamp-in-UTC", "payloads-metric-timestamp-in-UTC"),
    ),
    "command-verb-wrong": CodeSpec(
        E,
        "NCMD writes a device metric, or DCMD writes a node metric or another device's metric.",
        _ids(
            "operational-behavior-data-commands-ncmd-verb",
            "operational-behavior-data-commands-dcmd-verb",
        ),
    ),
    "rebirth-data-after-request": CodeSpec(
        E,
        "DATA more than 1 s after a rebirth request and before the new NBIRTH.",
        _ids("operational-behavior-data-commands-rebirth-action-1"),
    ),
    "rebirth-incomplete": CodeSpec(
        E,
        "After a requested rebirth, DATA came before the DBIRTH of a device that was online.",
        _ids("operational-behavior-data-commands-rebirth-action-2"),
    ),
    # -- behaviour probes (spbcheck.probes) --------------------------------------
    "primary-host-wait": CodeSpec(
        E,
        "The Edge Node published a birth without a valid online STATE of its Primary Host "
        "(right host id, online true, timestamp not older than the last STATE), or never "
        "published one after such a STATE.",
        _ids(
            "message-flow-edge-node-birth-publish-phid-wait",
            "message-flow-edge-node-birth-publish-phid-wait-id",
            "message-flow-edge-node-birth-publish-phid-wait-online",
            "message-flow-edge-node-birth-publish-phid-wait-timestamp",
            "operational-behavior-edge-node-birth-sequence-wait",
            "operational-behavior-primary-application-state-with-multiple-servers-state-subs",
        ),
    ),
    "primary-host-offline-ignored": CodeSpec(
        E,
        "After a valid offline STATE of its Primary Host the Edge Node did not publish NDEATH, "
        "disconnect and start a new session once the host was back.",
        _ids(
            "message-flow-edge-node-birth-publish-phid-offline",
            "operational-behavior-edge-node-termination-host-offline",
            "operational-behavior-edge-node-termination-host-offline-reconnect",
            "operational-behavior-primary-application-state-with-multiple-servers-walk",
        ),
    ),
    "primary-host-stale-offline": CodeSpec(
        E,
        "The Edge Node ended its session on an offline STATE older than the online one.",
        _ids("operational-behavior-edge-node-termination-host-offline-timestamp"),
    ),
    "rebirth-ignored": CodeSpec(
        E,
        "No NBIRTH after a rebirth request.",
        _ids("operational-behavior-data-commands-rebirth-action-2"),
    ),
    "host-state-not-republished": CodeSpec(
        E,
        "The Host did not republish its online STATE after an offline STATE on its own id.",
        _ids("message-flow-hid-sparkplug-state-message-delivered"),
    ),
    "host-reorder-no-rebirth": CodeSpec(
        E,
        "The Host sent no rebirth request when a seq gap was not filled within its Reorder "
        "Timeout.",
        _ids("operational-behavior-host-reordering-rebirth"),
    ),
    "host-reorder-too-early": CodeSpec(
        E,
        "The Host asked for a rebirth before its configured Reorder Timeout had elapsed.",
        _ids("operational-behavior-host-reordering-start"),
    ),
    "host-reorder-rebirth-after-fill": CodeSpec(
        E,
        "The Host asked for a rebirth although the missing seq arrived within the Reorder Timeout.",
        _ids("operational-behavior-host-reordering-success"),
    ),
    # -- STATE ----------------------------------------------------------------
    "state-invalid": CodeSpec(
        E,
        'STATE payload is not UTF-8 JSON {"online": bool, "timestamp": int}.',
        _ids(
            "host-topic-phid-birth-payload",
            "host-topic-phid-death-payload",
            "message-flow-phid-sparkplug-state-publish-payload",
            "operational-behavior-host-application-connect-birth-payload",
            "operational-behavior-host-application-death-payload",
            "payloads-state-birth-payload",
        ),
    ),
    "state-qos": CodeSpec(
        E,
        "STATE was not published with QoS 1.",
        _ids(
            "host-topic-phid-birth-qos",
            "host-topic-phid-death-qos",
            "operational-behavior-host-application-connect-birth-qos",
            "operational-behavior-host-application-death-qos",
            "payloads-state-birth",
        ),
    ),
    "state-not-retained": CodeSpec(
        E,
        "STATE was not published retained (seen via MQTT 5 retain-as-published).",
        _ids(
            "host-topic-phid-birth-retain",
            "host-topic-phid-death-retain",
            "operational-behavior-host-application-connect-birth-retained",
            "operational-behavior-host-application-death-retained",
        ),
    ),
    "state-stale": CodeSpec(W, "STATE timestamp went backwards for a host id.", ()),
    "check-failed": CodeSpec(
        W, "A plugin's check failed on this message; its own result for it is missing.", ()
    ),
}
#: The core's own codes, before any plugin adds its own.
CORE_CODES = frozenset(CODES)


def register(new: dict[str, CodeSpec]) -> None:
    """Add a plugin's codes. They check no Sparkplug requirement, so the coverage report
    stays the core's. Raises ValueError, and adds none, if any code is taken or names one."""
    for code, spec in new.items():
        if code in CODES:
            raise ValueError(f"code {code} is already registered")
        if spec.requirements:
            raise ValueError(f"code {code} names requirements; plugin codes cannot")
    CODES.update(new)


def severity(code: str) -> Severity:
    return CODES[code].severity
