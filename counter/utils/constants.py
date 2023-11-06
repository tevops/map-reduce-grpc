from pathlib import Path

HOME_FOLDER: Path = Path(__file__).parents[2]

OUTPUT: Path = HOME_FOLDER.joinpath("out")
LOGGER: Path = HOME_FOLDER.joinpath(
    "counter",
    "utils",
    "logging_configs",
    "config"
).with_suffix(".json")
INTERMEDIATE: Path = HOME_FOLDER.joinpath("intermediate")
CONFIG: Path = HOME_FOLDER.joinpath("config").with_suffix(".ini")


REFRESH_RATE: int = 3

# STRINGS
GENERAL = "General"
MANAGER = "Manager"
DRIVER = "Driver"
WORKER = "Worker"


PORT = "port"
M = "noOfReducers"
N = "noOfMappers"
TIMEOUT = "timeout"

# PROTO
MAP = "map"
REDUCE = "reduce"

# OTHER
refresh_rate = "refresh_rate"
EID = "00000000000x" # emepty task ID
NOMORETASKS = "NO-MORE-TASKS"
NOTASKSYET = "COME-AGAIN"