from pathlib import Path

homefolder = Path(__file__).parents[3]
intermediate_folder = homefolder.joinpath("intermediate")
out_folder = homefolder.joinpath("out")

def init_folders():
    for folder in [intermediate_folder, out_folder]:
        folder.mkdir(exist_ok=True)