

# DISTRIBUTED MAP REDUCE [PLAYGROUND]
A distributed map-reduce implementation over [gRPC](https://grpc.io/) in Python.

## Repository structure
````

./ 
  ├─ counter/
  │  ├─ grpc_files/
  │  │  ├─ *pb2*.py     # generated via grpcio
  │  │  └─ *.proto/     # source for grpcio
  │  ├─ utils/          # logging, constants, file-handling, misc utils
  │  ├─ client.py       # implements Worker, .map() and .reduce() methods
  │  ├─ manager.py      # calls .startDriver() methods (i.e. submits folder for counting)
  │  └─ server.py       # implements Driver methods
  ├─ main.py            # starts Workers, Driver and submits tasks to Driver  
  ├─ ./intermediate     # created by main.py
  ├─ ./out              # created by main.py
  ├─ config.ini         # used by main.py
  └─ tests
     ├─ unit
     └─ integration
        

````
> [!NOTE]  
> To run - create a folder with ```*.txt``` files in it (referred as ```/path/to/input/file/``` below) - and the final results will appear in ```out``` directory (*created).

## Brief
```Driver``` divides the total work as tasks to ```Worker```s as they request. Both of the classes can be started independently
regardless of order. ```Driver``` is assigned which input folder to apply counting on via ```manager.py```. Workers
(once started) ask for tasks from ```Driver``` until the latter runs out of them. If all tasks are complete, empty messages are
exchanged and everyone shuts down.

### Design

The ```Driver``` manages a task state machine where each task moves through three states: **PENDING** → **ASSIGNED** → **COMPLETED**. All shared state is protected by a lock for thread safety under concurrent worker requests.

A phase barrier enforces ordering: all map tasks must complete before any reduce task is dispatched. The number of map tasks is determined by the actual number of input files (not the config value). If a worker crashes or stalls, assigned tasks that exceed a timeout are automatically re-queued and handed to the next available worker.

## Usage

```bash
    python -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    export PYTHONPATH=.
```

```config.ini``` file has timeout and port values for  ```Driver``` and ```Worker``` classes set. To add a worker 
copy one of the current workers and edit. In case of port-collision you will be warned. Options under ```Manager``` key define the reduce task parameters.

#### In detail:
###### Driver

The entry in ```config.ini``` for ```Driver``` (i.e. server)
```ini
[Driver]
port = 4000
timeout = 60
```

To simply run the ```Driver``` use
```bash
    python main.py --run Driver
```
However, it will be just running on the port, idly. While to submit
wordcount task to ```Driver``` :
```bash
    python main.py --input_file /path/to/input/file/
```

Then it will start dispatching the tasks.
For ease of use these two options can be combined by running 

```bash
    python main.py --run Driver --input_file /path/to/input/file/
```
in which case the ```Driver``` will start and immediately move to dispatching the map-reduce operation for the files (if a ```Worker``` asks for it).

###### WORKER

A sample entry for ```Worker``` (i.e. client) in the ```config.ini``` file:
```ini
[Worker]
port = 4001
timeout = 60
```


Starting a client is simply by:
```bash
    python main.py --run Worker1
```

... or any other ```Worker[#]``` defined in ```config.ini```. 'Like driver like worker' - this command will simply up a ```Worker``` unless one runs it with ```--engage``` flag. i .e:
```bash
    python main.py --run Worker1 --engage
```

In which case the ```Worker1``` will be started and the ```Worker.askForTask()``` method invoked - which will attempt to apply ```Driver.requestTask()``` - the task dispatching method. The latter will hand either a ```map``` or ```reduce``` task piece, whichever is not completed, until runs out of tasks. In this case the ```Worker``` is notified with ```status(300)```. Then everyone shuts down.

The number of reduce buckets is configured in ```config.ini```:

```ini
[Manager]
noOfReducers = 20
```
The number of map tasks is determined automatically from the input files.

Pushing a **running** worker to ask for a concrete task:
```bash
    python main.py --engage_worker Worker#num
```
This is in case previously the ```Worker``` was started **without** ```--engage``` flag. With ```--engage``` flag the ```Worker``` starts to ask for tasks from ```Driver``` right upon startup. **If** there is no ```Driver``` running a ```Worker``` re-attempts every 5 seconds. Once a ```Driver``` is up and has a task to hand-over - a ```Worker``` will get a task.

## Tests

```bash
    pytest tests
```
