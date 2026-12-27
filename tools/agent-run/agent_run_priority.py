"""Project defaults and background limits, separate from legacy config.json."""

from dataclasses import dataclass
from fnmatch import fnmatchcase
import json
import os
from pathlib import Path

from agent_run_cpu import read_state, write_state

CLASSES = ("normal", "background")
POLICY = "priorities.json"
LAST_TURN = "background-turn.json"


@dataclass(frozen=True)
class Policy:
    max_mem: int = 8 << 30
    max_vram: int = 6 << 30
    keep_mem: int = 4 << 30
    keep_vram: int = 4 << 30
    after_seconds: int = 900
    last_turn: float = 0


def background(job):
    return job.get("priority") == "background"


def legacy(job):
    return "priority" not in job or job.get("legacy", False)


def check_class(value):
    if value not in CLASSES:
        raise ValueError("priority must be normal or background")
    return value


def rules(config):
    projects = config.get("projects", {})
    if not isinstance(projects, dict):
        raise ValueError("projects must map path patterns to priorities")
    for pattern, value in projects.items():
        if not os.path.isabs(os.path.expanduser(pattern)):
            raise ValueError("Project patterns must be absolute or start with ~/")
        check_class(value)
    return projects


def load(root, reader=Path.read_text):
    try:
        config = json.loads(reader(root / POLICY))
    except FileNotFoundError:
        return {}
    if not isinstance(config, dict) or config.keys() - {
            "projects", "max_mem", "max_vram", "keep_mem", "keep_vram", "after_seconds"}:
        raise ValueError(f"Expected an object with known keys in {POLICY}")
    rules(config)
    return config


def policy(root, memory, reader=Path.read_text):
    config = load(root, reader)
    values = {}
    for key in ("max_mem", "max_vram", "keep_mem", "keep_vram"):
        if key in config:
            value = config[key]
            if not isinstance(value, str):
                raise ValueError(f"{key} must be a size such as 4G")
            values[key] = 0 if key.startswith("keep") and value == "0" else memory(value)
    seconds = config.get("after_seconds", Policy.after_seconds)
    if type(seconds) is not int or seconds < 1:
        raise ValueError("after_seconds must be a positive integer")
    last = read_state(root, LAST_TURN).get("started", 0)
    return Policy(**values, after_seconds=seconds, last_turn=last if type(last) in (float, int) else 0)


def resolve(root, flag, cwd):
    if flag is not None:
        return check_class(flag)
    if "AGENT_RUN_PRIORITY" in os.environ:
        return check_class(os.environ["AGENT_RUN_PRIORITY"])
    path = Path(cwd)
    for pattern, value in reversed(rules(load(root)).items()):
        if any(fnmatchcase(str(parent), os.path.expanduser(pattern)) for parent in (path, *path.parents)):
            return value
    return "normal"


def manage(queue, args):
    with queue.gate():
        config = load(queue.root)
        projects = config.setdefault("projects", {})
        if args.list_priorities:
            for pattern, value in projects.items():
                print(f"{pattern}  {value}")
            return
        if args.set_priority:
            pattern, value = args.set_priority
            projects.pop(pattern, None)  # The most recently set matching rule wins.
            projects[pattern] = check_class(value)
        elif projects.pop(args.remove_priority, None) is None:
            raise ValueError("No such project pattern")
        rules(config)
        write_state(queue.root, config, POLICY)
