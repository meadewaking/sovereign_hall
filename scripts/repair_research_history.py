"""Preview or apply verified historical research corrections, with a SQLite backup."""
import argparse
import json
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT.parent))
from sovereign_hall.services.research_history_repair import repair_history


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', type=Path, default=ROOT / 'data/sovereign_hall.db')
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--backup-dir', type=Path)
    args = parser.parse_args()
    print(json.dumps(repair_history(args.db, apply=args.apply, backup_dir=args.backup_dir), ensure_ascii=False, indent=2))
