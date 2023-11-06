from counter.grpc_files import driver_pb2
from counter.server import no_more_tasks
from counter.utils import main_logger


def test_task_metadata():
    """
        message taskMetadata {
            int32 mapID = 1;
            string taskID = 2;
            string taskType = 3;
            int32 reduceID = 4;
            string inputFile = 5;
            int32 noOfReducers = 6;
        }
    :return:
    """
    try:
        request = driver_pb2.taskMetadata(
            mapID=1,
            taskID="0x11",
            taskType="map",
            reduceID=1,
            inputFile="input_file",
            noOfReducers=3,
        )
        print(request)
    except Exception as e:
        main_logger.critical(e)
        assert False

def test_task_status():

    """
        taskStatus {
               string taskID = 1;
            }
    """

    try:
        request = driver_pb2.taskStatus(
            taskID="0x11",
        )
        print(request)
    except Exception as e:
        main_logger.critical(e)
        assert False


def test_empty_task():

    """
        taskStatus {
               string taskID = 1;
            }
    """

    try:
        request = no_more_tasks()
        print(request)
    except Exception as e:
        main_logger.critical(e)
        assert False