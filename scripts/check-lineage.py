#!/usr/bin/env python3
"""check-lineage.py <lineage.jsonl> --run <run dir> --recording <dir> --registry <dir> --definitions <dir> [--trace <unitId>]

Follows the lineage of one core run from its verdicts back to what they were made of, reading files only: every work record names the
run of the events; the definitions, the mapping release, the head and its attestation the events name are the bytes in the registry, and
the head and the attested statement name that release; the offset ranges are the whole captured partitions, whose bytes are those of the
manifest; the journals are the files the run wrote, under the data contract in schemas/ (forseti gate --engine flink and the unit tests
check the rows against it). It does not verify the signature: forseti run did before START. Exit 0 when every link holds, 1 with each broken
link printed. --trace prints the path of one unit's verdicts. Needs jsonschema (an oracle dependency)."""
import argparse
import base64
import hashlib
import json
import sys
from datetime import datetime
from pathlib import Path

from jsonschema import Draft202012Validator

SCHEMA = Path(__file__).resolve().parent.parent / "schemas" / "lineage-facets-1.1.0.schema.json"
CONTRACT = SCHEMA.with_name("forseti-journals-1.1.0.odcs.json")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def load(path):
    return json.loads(path.read_text(encoding="utf-8"))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("lineage", type=Path)
    for name in ("run", "recording", "registry", "definitions"):
        p.add_argument("--" + name, type=Path, required=True)
    p.add_argument("--trace")
    a = p.parse_args()
    problems = []

    def check(ok, text):
        if not ok:
            problems.append(text)

    record = load(a.run / "run.json")
    run_id = record["runId"]
    events = [json.loads(line) for line in a.lineage.read_text(encoding="utf-8").splitlines()]
    events = [e for e in events if e["run"]["runId"] == run_id]
    if [e["eventType"] for e in events] != ["START", "COMPLETE"]:
        print(f"run {run_id}: events {[e['eventType'] for e in events]}, want START then COMPLETE")
        return 1
    start, end = events
    check(datetime.fromisoformat(start["eventTime"]) <= datetime.fromisoformat(end["eventTime"]), "COMPLETE is older than START")
    check(start["job"] == end["job"] and end["job"]["name"] == f"{record['engine']}.{record['scope']}", "the events' job is not the run's")
    check([{k: d[k] for k in d if k != "inputFacets"} for d in end["inputs"]] == start["inputs"], "START and COMPLETE name different inputs")

    schema = load(SCHEMA)

    def facet(value, kind, where):
        s = {"$schema": schema["$schema"], "$ref": "#/$defs/" + kind, "$defs": schema["$defs"]}
        for e in Draft202012Validator(s).iter_errors(value):
            problems.append(f"{where}: {e.json_path} {e.message[:200]}")

    for e in events:
        facet(e["run"]["facets"]["forseti_pins"], "Pins", e["eventType"])
    pins = end["run"]["facets"]["forseti_pins"]
    check({k: v for k, v in pins.items() if k != "recordingManifestSha256"} == start["run"]["facets"]["forseti_pins"], "START and COMPLETE carry different pins")
    check({k: pins[k] for k in record["pins"]} == record["pins"], "the event's pins are not those of run.json")
    digests = record["fixtureDigests"]
    for name, got, want in (("generation", pins["generation"], record["generation"]),
                            ("registeredRowSha256", pins["registeredRowSha256"], record["registeredRowSha256"]),
                            ("rulesDigest", pins["rulesDigest"], digests["rulesDigest"]),
                            ("releaseSha256", pins["head"]["releaseSha256"], digests["releaseSha256"]),
                            ("recordingManifestSha256", pins.get("recordingManifestSha256"), digests["recordingManifestSha256"])):
        check(got == want, f"{name} is not that of run.json")
    check(pins["job"]["runId"] == run_id, "pins.job.runId is not the event's run ID")

    # verdict -> run
    verdicts = {}
    for f in sorted((a.run / "journals" / "forseti.work-records").glob("*.jsonl")):
        for line in f.read_text(encoding="utf-8").splitlines():
            row = json.loads(line)
            if row["key"] is None:
                continue                                    # progress
            value = row["value"]
            key = json.dumps(row["key"], sort_keys=True)
            if "body" not in value:
                verdicts.pop(key, None)                     # deleted
                continue
            check(value["envelope"]["pins"] == record["pins"], f"{f.name}: a row's pins are not the run's: {key}")
            verdicts[key] = value["body"]                   # the last revision
    check(verdicts, "no work record")

    # run -> governed definitions, mapping release, signed head
    versions = {(d["name"], d["facets"]["version"]["datasetVersion"]) for d in end["inputs"] if d["namespace"].startswith("bifrost://")}
    judged_with = set()
    for device, d in pins["definitions"].items():
        manifest = load(a.definitions / "recipe" / d["templateRef"] / d["version"] / "manifest.json")
        body = a.definitions / "recipe" / d["templateRef"] / d["version"] / "recipe-setpoints.yaml"
        check(sha(body) == d["sha256"] == manifest["contentSha256"], f"{device}: the definition bytes are not {d['sha256']}")
        judged_with.add(("recipe/" + d["templateRef"], f"{d['version']}@sha256:{d['sha256']}"))
    head, mappings = pins["head"], a.registry / "mappings"
    check(sha(mappings / "heads" / (head["stream"] + ".json")) == head["headSha256"], "the head file is not the one named")
    check(sha(mappings / "head-attestations" / (head["stream"] + ".dsse.json")) == head["attestationSha256"], "the head attestation is not the one named")
    release = {"id": head["releaseId"], "version": head["version"], "sha256": head["releaseSha256"]}
    check(load(mappings / "heads" / (head["stream"] + ".json")) == release, "the head names another release")
    statement = base64.b64decode(load(mappings / "head-attestations" / (head["stream"] + ".dsse.json"))["payload"])
    said = json.loads(statement)["predicate"]
    check(hashlib.sha256(statement).hexdigest() == head["statementSha256"], "the attested statement is not the one named")
    check((said["release"], said["headVersion"], said["streamId"]) == (release, head["headVersion"], head["stream"]), "the attested statement names another release, head version or stream")
    releases = [f for f in mappings.rglob("release.json") if sha(f) == head["releaseSha256"]]
    check(len(releases) == 1, f"{len(releases)} releases with the digest {head['releaseSha256']}")
    judged_with.add(("mapping/" + head["releaseId"], f"{head['version']}@sha256:{head['releaseSha256']}"))
    check(versions == judged_with, f"the governed inputs are {sorted(versions)}, the pins say {sorted(judged_with)}")

    # run -> captured topics
    check(sha(a.recording / "manifest.json") == pins.get("recordingManifestSha256"), "the recording is not the one named")
    captured = load(a.recording / "manifest.json")["digests"]
    topics = {}
    for d in end["inputs"]:
        if not d["namespace"].startswith("kafka://"):
            continue
        offsets = d["inputFacets"]["forseti_offsets"]
        facet(offsets, "Offsets", d["name"])
        topic = next((t for t in record["subscribed"] if d["name"].endswith(t)), None)
        topics[topic] = d["name"]
        if topic is None:
            continue                                        # reported below
        check(offsets["ranges"] == record["offsetRanges"].get(topic, {}), f"{d['name']}: the ranges are not those of run.json")
        check(set(offsets["ranges"]) == {str(n) for n in record["subscribed"][topic]}, f"{d['name']}: partitions {sorted(offsets['ranges'])}, subscribed {record['subscribed'][topic]}")
        for partition, (lo, hi) in offsets["ranges"].items():
            f = a.recording / topic / (partition + ".jsonl")
            lines = sum(1 for _ in f.open("rb")) if f.is_file() else 0
            check((lo, hi) == (0, lines), f"{d['name']}/{partition}: read [{lo}, {hi}), the capture holds {lines}")
            check(f.is_file() and sha(f) == captured.get(f"{topic}/{partition}.jsonl"), f"{d['name']}/{partition}: the captured bytes are not those of the manifest")
    check(set(topics) == {t for t, ps in record["subscribed"].items() if ps}, f"input topics {sorted(map(str, topics))}")

    # run -> journals
    written = {d.name: {f.name: sha(f) for f in d.iterdir()} for d in (a.run / "journals").iterdir()}
    if (a.run / "quarantine").is_dir():
        written["forseti.quarantine"] = {f.name: sha(f) for f in (a.run / "quarantine").iterdir()}
    contract = load(CONTRACT)
    described = {t for s in contract["schema"] for c in s["customProperties"] if c["property"] == "topics" for t in c["value"]}
    named = {}
    for d in end["outputs"]:
        facet(d["outputFacets"]["forseti_journal"], "Journal", d["name"])
        check((d["namespace"], d["facets"]["version"]["datasetVersion"]) == (f"forseti://{record['scope']}", run_id), f"{d['name']}: not an output of this run")
        named[d["name"]] = d["outputFacets"]["forseti_journal"]["files"]
        c = d["outputFacets"]["forseti_contract"]
        facet(c, "Contract", d["name"])
        check((c["id"], c["version"], c["sha256"], c["topic"]) == (contract["id"], contract["version"], sha(CONTRACT), d["name"]) and c["topic"] in described,
              f"{d['name']}: the data contract is not {CONTRACT.name}")
    check(named == written, "the outputs are not the journals the run wrote")
    check(start["outputs"] == [], "START names outputs")

    if a.trace:
        found = [v for v in verdicts.values() if v["unitId"] == a.trace]
        check(found, f"no verdict for {a.trace}")
        for v in found:
            print(f"{a.trace} at {v['readPoint']}: {v['status']} {v['insufficiencyReasons']}")
            print(f"  run         {run_id} ({end['job']['namespace']}/{end['job']['name']}, {end['eventTime']})")
            for device, d in pins["definitions"].items():
                if device == v["readPoint"] or device.startswith(v["readPoint"] + ":"):
                    print(f"  definition  {device}: {d['templateRef']} {d['version']} {d['sha256'][:12]}")
            print(f"  rules       {head['releaseId']} {head['version']} {head['releaseSha256'][:12]}, signed head {head['stream']} v{head['headVersion']}")
            print(f"  data        {', '.join(sorted(topics.values()))}")
    for x in problems:
        print("broken: " + x)
    if not problems:
        print(f"lineage: {len(verdicts)} verdicts, {len(end['inputs'])} inputs, {len(named)} outputs, every link holds")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
