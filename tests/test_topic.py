import pytest

from spbcheck.topic import MessageType, Topic, TopicError


@pytest.mark.parametrize(
    "text",
    [
        "spBv1.0/G/NBIRTH/N",
        "spBv1.0/G/DDATA/N/D",
        "spBv1.0/G/NCMD/N",
        "spBv1.0/STATE/host-1",
    ],
)
def test_valid_topics_round_trip(text: str) -> None:
    assert str(Topic.parse(text)) == text


@pytest.mark.parametrize(
    "text",
    [
        "spAv1.0/G/NBIRTH/N",
        "spBv1.0/G/NBIRTH",
        "spBv1.0/G/NBIRTH/N/D",
        "spBv1.0/G/DBIRTH/N",
        "spBv1.0/G/BOGUS/N",
        "spBv1.0/STATE",
        "spBv1.0/STATE/h/x",
        "spBv1.0//NDATA/N",
        "spBv1.0/G/NDATA/",
    ],
)
def test_invalid_topics_are_rejected(text: str) -> None:
    with pytest.raises(TopicError):
        Topic.parse(text)


@pytest.mark.parametrize("bad", ["a+b", "a#", "a\0b"])
def test_segments_reject_wildcards(bad: str) -> None:
    with pytest.raises(TopicError):
        Topic(MessageType.NDATA, group=bad, node="n")


def test_state_topics_have_no_node() -> None:
    topic = Topic.parse("spBv1.0/STATE/h")
    assert topic.host_id == "h"
    with pytest.raises(TopicError):
        _ = topic.node_key
    with pytest.raises(TopicError):
        Topic(MessageType.STATE, host_id="h", group="g")


def test_node_topics_reject_device() -> None:
    with pytest.raises(TopicError):
        Topic(MessageType.NDATA, group="g", node="n", device="d")
