"""Refresh Chicago data from the API through Snowflake and export the reporting views"""

import argparse

if __package__:
    from .pull_chicago_inspections import extract
    from .load_snowflake import run
else:
    from pull_chicago_inspections import extract
    from load_snowflake import run


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bootstrap", action="store_true")
    parser.add_argument("--extract-only", action="store_true")
    args = parser.parse_args()
    try:
        manifest = extract()
        if args.extract_only:
            print(f"Snapshot manifest: {manifest}")
        else:
            run(manifest, args.bootstrap)
    except Exception as error:
        detail = str(error) if isinstance(error, ValueError) else type(error).__name__
        print(f"CHICAGO REFRESH: FAIL ({detail})")
        raise SystemExit(1) from None


if __name__ == "__main__":
    main()
