

# CAUSAL FOUNDRY COUNTER
Performs a distributed map-reduce program to solve the word count problem on
your local machine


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
  ├─ intermediate       # created by main.py
  ├─ output             # created by main.py
  ├─ config.ini         # used by main.py
  └─ tests
     ├─ unit
     └─ integration
        

````
> [!NOTE]  
> The only reason for pushing directory of ```input_files``` to git is to make the <b>testing easy</b> - under normal circumstances I would include it in ```.gitignore```

## Brief
```Driver``` divides the total work as tasks to ```Worker```s as they request. Both of the classes can be started independently
regardless of order. ```Driver``` is assigned which input folder to apply counting on via ```manager.py```. Meanwhile, workers
once started ask for tasks from ```Driver``` until the latter runs out of them. If all tasks are complete, empty messages are
exchanged and everyone shuts down via ```wait_for_termination(timeouot: int)```.

## Usage
> [!NOTE]  
> It was developed using python3.8 hence make sure have the following setup if you are on a Linux machine.
```bash
    python -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    export PYTHONPATH=.
```

```config.ini``` file has timeout and port values for  ```Driver``` and ```Worker``` classes set. To add a worker 
copy one of the current workers and edit. In case of port-collision you will be warned. Optionos under ```Manager``` key define the reduce and map task parameters.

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
For ease of use these two options can be combined and running 

```bash
    python main.py --run Driver --input_file /path/to/input/file/
```
in which case the ```Driver``` will start and immediately move to dispatching the map-reduce operation for the files - of course if and only if a, if a ```Worker``` asks for it.. 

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
As per ```config.ini``` N map and M reduce operations will be performed.

```ini
[Manager] # while values are editable, keys are sacred
noOfReducers = 2 # ~ M
noOfMappers = 2 # ~ N

```
Pushing a **running** worker to ask for a concrete task:
```bash
    python main.py --engage_worker Worker#num
```
This is in case previously the ```Worker``` was started **without** ```--engage``` flag. With ```--engage``` flag the ```Worker``` starts to ask for tasks from ```Driver``` right upon startup. **If** there is no ```Driver``` running a ```Worker``` re-attempts every 5 seconds. Once a ```Driver``` is up and has a task to hand-over - a ```Worker``` will get a task.

<br>

> [!NOTE]  
> Logging level.
Controlling logging level is done via ```--llevel:[LEVEL]``` type argument. e.g. to set the worker_logger's level at ```DEBUG``` run like this.
```bash
    python main.py --run Worker1 --engage --llevel:DEBUG
```

