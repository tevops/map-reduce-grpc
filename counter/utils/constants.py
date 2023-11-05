from pathlib import Path

HOME_FOLDER: Path = Path(__file__).parents[2]
INTEMEDIATE: Path = HOME_FOLDER.joinpath("intermediate")
OUTPUT: Path = HOME_FOLDER.joinpath("out")

REFRESH_RATE: int = 3