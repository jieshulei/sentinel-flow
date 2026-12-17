"""Run all recovery experiments and export a stand-alone viewer."""

import argparse
import json
from pathlib import Path

from recovery_lab.experiment import experiment, export

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--out", type=Path, default=Path("runs/recovery"))
    args = parser.parse_args()
    result = experiment(args.rounds)
    export(result, args.out)
    print(json.dumps(result["summary"], indent=2))
    print("Six-case matrix stable across repetitions:", result["stable"])
    print(args.out / "report.html")
