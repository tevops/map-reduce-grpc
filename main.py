import sys

from pathlib import Path
from functools import partial
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor

from counter.server import start_driver
from counter.client import start_worker
from counter.manager import (
    submit_task_to_driver,
    engage_worker,
)
from counter.utils import (
    main_logger,
    constants,
    Config,
    config,
)

import subprocess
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
        '--input_file', '-i',
        help="Path to folder which contains *.txt files to count words from."
    )

    parser.add_argument(
        '--engage', action='store_true', default=False,
        help="Whether the worker should attempt asking for tasks upon starting."
    )


    parser.add_argument(
        '--engage_worker', '-e',
        help="Push a running worker per config.ini (e.g. Worker1) to ask for tasks"
    )

    # PLACEHOLDERS
    parser.add_argument('--llevel:DEBUG', action="store_true")
    parser.add_argument('--llevel:INFO', action="store_true")
    parser.add_argument('--llevel:WARNING', action="store_true")
    parser.add_argument('--llevel:CRITICAL', action="store_true")


    return parser.parse_args()


def run_all_workers_and_engage():
    """ Run all workers defined in config.ini simultaneously."""
    def run_parallel(client_calls):
        with ThreadPoolExecutor() as executor:
            running_tasks = [
                executor.submit(call) for call in client_calls
            ]
            for running_task in running_tasks:
                running_task.result()

    calls = [
        partial(
            start_worker,
            port=config.workers.get(worker)[constants.PORT],
            timeout=config.workers.get(worker)[constants.TIMEOUT],
            engage=True,
        ) for worker in config.workers]

    run_parallel(client_calls=calls)


def engage_running_worker(args):
    """ Pushes a running Worker to ask for task from Driver. """
    main_logger.debug(f"ENGAGING WORKER {args.engage_worker}")
    if args.engage_worker in config.workers:
        worker_config = config.workers[args.engage_worker]
        success = engage_worker(port=worker_config.get(constants.PORT))
        if success:
            sys.exit(0)
    else:
        main_logger.critical(f"NO WORKER {args.engage} DEFINED IN {config.path}")

def start_server(args, config: Config):
    """
    Starts either the
        - Driver
        - A single Worker
        - All Workers which are defined in config.ini
        - Submits a task to Driver

    :param args: Argparse args
    :param config: Config object based on config.ini

    """
    main_logger.debug("STARTING SERVER")

    if args.run == "Driver":

        start_driver(
            port=config.driver[constants.PORT],
            timeout=config.driver[constants.TIMEOUT],
            input_file=check_input_file_arg(args.input_file) if args.input_file else None,
        )

    elif args.run == "all_workers":

        run_all_workers_and_engage()

    elif args.run.startswith("Worker"):

        try:
            worker_config =  config.workers.get(args.run)
            start_worker(
                port=worker_config[constants.PORT],
                timeout=worker_config[constants.TIMEOUT],
                engage=args.engage,
            )

        except KeyError:
            main_logger.critical(f"DEFINE {args.start} IN config.ini FILE")
    else:
        pass


def check_input_file_arg(input_file: str) -> str:
    """ Checks whether the input file exists and is a folder. """

    main_logger.debug("CHECKING INPUT FILE")
    input_file = Path(input_file)
    if input_file.exists():
        if input_file.is_dir():
            return input_file.as_posix()
        else:
            raise ValueError(
                f"Provided --input_file at "
                f"{input_file.as_posix()} "
                f"is not a directory")
    else:
        raise FileNotFoundError(
            f"Provided input file "
            f"at {input_file.as_posix()} "
            f"does not exist")


def count_words(args):
    """
    Submits the task to idly running Driver class.

    :param args: Argparse args.
    """
    main_logger.debug(
        "COUNTING WORDS"
    )

    submit_task_to_driver(
        filesDirectory=check_input_file_arg(
            args.input_file
        )
    )

def cli(args):
    constants.REFRESH_RATE = config.refresh_rate

    if args.run:
        start_server(
            args=args,
            config=config,
        )

    elif args.input_file:
        count_words(args=args)

    elif args.engage_worker:
        engage_running_worker(args=args)

if __name__ == '__main__':
    cli(parse_args())
