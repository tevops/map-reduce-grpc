from pathlib import Path
from argparse import ArgumentParser

from counter.server import start_driver
from counter.client import start_worker
from counter.manager import (
    submit_task_to_driver,
    engage_worker,
)
from counter.utils import (
    empty_folders,
    main_logger,
    constants,
    config,
)


def parse_args():
    parser = ArgumentParser(
                        prog="WordCounter",
                        description="Counts words",
                        epilog=f"\n - What do you read, my lord?"
                               f"\n - Words, words, words."
                               f" \t\t\t William Shakespeare, Hamlet .")


    parser.add_argument(
        '--run', '-r',
        help="A key as per config.ini (e.g. Driver, Worker1)"
    )

    parser.add_argument(
        '--engage', '-e', default="Worker1",
        help="A Worker key as per config.ini (e.g. Worker1)"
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
        start_driver(**config.driver)
    elif args.run.startswith("Worker"):
        try:
            worker_config =  config.workers.get(args.run)
            start_worker(**dict(worker_config.items()))

        except KeyError:
            main_logger.critical(f"DEFINE {args.start} IN config.ini FILE")
    else:
        pass

def engage(args):
    main_logger.debug(f"ENGAGING WORKER {args.engage}")
    if args.engage in config.workers:
        engage_worker(worker=args.engage)
    else:
        main_logger.critical(f"NO WORKER {args.engage} DEFINED IN {config.path}")
def count_words(args):
    empty_folders()
    main_logger.debug("COUNTING WORDS")
    input_file = Path(args.input_file)
    if input_file.exists():
        if input_file.is_dir():
            submit_task_to_driver(filesDirectory=input_file.as_posix())
        else:
            raise ValueError(f"Provided --input_file at {input_file.as_posix()} is not a directory")
    else:
        raise FileNotFoundError(f"Provided input file at {input_file.as_posix()} does not exist")
def cli(args):
    constants.REFRESH_RATE = config.refresh_rate

    if args.run:
        start_server(
            args=args,
            config=config,
        )

    elif args.input_file:
        count_words(args=args)

    elif args.engage:
        engage(args=args)

if __name__ == '__main__':
    cli(parse_args())
