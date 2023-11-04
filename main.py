<<<<<<< HEAD
=======
<<<<<<< HEAD
>>>>>>> e802bf5bdba891cc186f8e0f13d1ccc0a61c9681
from argparse import ArgumentParser
from configparser import ConfigParser
from copy import deepcopy
from pathlib import Path

from counter.driver import start_driver
from counter.utils import main_logger
from counter.worker import start_worker
from counter.manager import submit_task


def parse_configs():
    config = ConfigParser()
    config.optionxform = str
    config.read('config.ini')
    return config

def get_workerPorts(config: ConfigParser)-> str:
    return ",".join([
        config[cc]["port"] for cc, _ in config.items() if cc.startswith("Worker")
    ])
<<<<<<< HEAD
=======
=======
from pathlib import Path
from copy import deepcopy
from argparse import ArgumentParser

from counter.driver import start_driver
from counter.worker import start_worker
from counter.manager import submit_task
from counter.utils import (
    get_workerPorts,
    parse_configs,
    main_logger,
)
>>>>>>> 75e536666533a7178699159358bb94f7e32a65f6
>>>>>>> e802bf5bdba891cc186f8e0f13d1ccc0a61c9681


def parse_args():
    parser = ArgumentParser(
                        prog="WordCounter",
                        description="Counts words",
                        epilog=f"\n - What do you read, my lord?"
                               f"\n - Words, words, words."
                               f" \t\t\t William Shakespeare, Hamlet .")


    parser.add_argument(
        '--run', '-r', default="Nothing",
        help="A key as per config.ini (e.g. Driver, Worker1)"
    )

    parser.add_argument(
        '--input_file', '-i',
        help="Path to folder which contains *.txt files to count words from."
    )

    # PLACEHOLDERS
    parser.add_argument('--llevel:DEBUG', action="store_true")
    parser.add_argument('--llevel:INFO', action="store_true")
    parser.add_argument('--llevel:WARNING', action="store_true")
    parser.add_argument('--llevel:CRITICAL', action="store_true")


    return parser.parse_args()

def start_server(args, config):
    main_logger.debug("STARTING SERVER")
    if args.run == "Driver":
        start_driver(**dict(config['Driver'].items()))
    elif args.run.startswith("Worker"):
        try:
            start_worker(**dict(config[args.run].items()))
        except KeyError:
            main_logger.critical(f"DEFINE {args.start} IN config.ini FILE")
    else:
        pass

def count_words(args, config):
    main_logger.debug("COUNTING WORDS")
    input_file = Path(args.input_file)
    if input_file.exists():
        if input_file.is_dir():
            params = deepcopy(dict(config["Manager"]))

            params.update(
                {
                    "filesDirectory": args.input_file,
                    "port": int(config['Driver'].get("port")),
                    "workerPorts": get_workerPorts(config=config),
                }
            )
            submit_task(**params)
        else:
            raise ValueError(f"Provided --input_file at {input_file.as_posix()} is not a directory")
    else:
        raise FileNotFoundError(f"Provided input file at {input_file.as_posix()} does not exist")
def cli(args):
    config = parse_configs()
    if args.run:
        start_server(args=args, config=config)

    if args.input_file:
        count_words(args=args, config=config)

if __name__ == '__main__':
    cli(parse_args())
