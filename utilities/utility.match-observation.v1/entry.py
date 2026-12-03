"""Compare two installed observations passed as strings."""
import json
import sys


def main():
    values = json.load(sys.stdin)["input"]
    json.dump({"matches": values["left"] == values["right"]}, sys.stdout)


if __name__ == "__main__":
    main()
