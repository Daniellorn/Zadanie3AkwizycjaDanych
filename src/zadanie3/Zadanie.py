import os
import json
import apache_beam as beam
from apache_beam.io import fileio


#INPUT_PATTERN = "advisory-database/advisories/github-reviewed/*/*/*/*.json"
INPUT_PATTERN = os.path.join(os.path.abspath('advisory-database/advisories/github-reviewed/*/*/*/'), '*.json')
OUTPUT_PREFIX = "output/advisory_stats"

def extract_records(advisory):
    db_specific = advisory.get("database_specific") or {}
    if not db_specific.get("github_reviewed", False):
        return
    if advisory.get("withdrawn"):
        return

    year = (advisory.get("published") or "")[:4]
    cwes = set(db_specific.get("cwe_ids") or [])
    projects = {
        item["package"]["name"]
        for item in (advisory.get("affected") or [])
        if isinstance(item.get("package"), dict) and item["package"].get("name")
    }

    if not year or not cwes or not projects:
        return

    for cwe in cwes:
        for project in projects:
            yield (year, cwe, project)


def format_year_stats(element):
    year, cwe_entries = element
    cwes_list = [
        {
            "cwe": cwe,
            "top_projects": [project for _, project in top_projects],
        }
        for cwe, top_projects in sorted(cwe_entries, key=lambda x: x[0])
    ]
    return json.dumps({"year": year, "cwes": cwes_list}, ensure_ascii=False)


def run_pipeline(input_pattern: str = INPUT_PATTERN, output_prefix: str = OUTPUT_PREFIX):
    with beam.Pipeline() as p:
        (
            p
            | "Znajdujemy pliki" >> fileio.MatchFiles(input_pattern)
            | "Czytamy dane" >> fileio.ReadMatches()
            | "ParseJSON" >> beam.Map(lambda f: json.loads(f.read_utf8()))
            | "Wyciagamy potrzebne informacje. Wynik: (rok, cwe, projekt)" >> beam.FlatMap(extract_records)
            | "CountPerProject" >> beam.combiners.Count.PerElement()
            | "Zmienia krotke na: ((rok, cwe): (liczba wystapien danego projektu w calej bazie, projekt)" >> beam.Map(
                lambda kv: ((kv[0][0], kv[0][1]), (kv[1], kv[0][2]))
            )
            | "Top10Projects" >> beam.combiners.Top.LargestPerKey(10)
            | "KeyByYear" >> beam.Map(lambda kv: (kv[0][0], (kv[0][1], kv[1])))
            | "GroupByYear" >> beam.GroupByKey()
            | "FormatJSON" >> beam.Map(format_year_stats)
            | "WriteOutput" >> beam.io.WriteToText(
                output_prefix,
                file_name_suffix=".jsonl",
                num_shards=1,
                shard_name_template="",
            )
        )