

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
Entry in ```config.ini``` for ```Driver``` (i.e. server)
```ini
[Driver]
port = 4000
timeout = 60
```


and one for ```Worker``` (i.e. client)
```ini
[Worker]
port = 4001
timeout = 60
```


Starting a client is simply by:
```bash
    python main.py --run Worker1
```
... or any other ```Worker[#]``` defined in config.ini


Similarly for the ```Driver```  
```bash
    python main.py --run Driver
```

Submitting wordcount task to ```Driver``` :
```bash
    python main.py --input_file input_files/
```
and as per ```config.ini``` N map and M reduce operations will be performed.
```ini
[Manager] # while values are editable, keys are sacred
noOfReducers = 2 # ~ M
noOfMappers = 2 # ~ N

```
Engaging a worker to ask for a concrete task:

```bash
    python main.py --engage Worker1
```
This feature was implemented to comply with 
>"
>You should be able to start workers and drivers in any order; workers
>should wait for the driver to start, then **ask the driver** for concrete
>tasks , one at a time, until all work is done.
>"

Alternatively I could have implemented the requesting of tasks upon
initialization of Worker, e.g. at 
``` python 
def start_worker(*_, **_):...
```
of  ```counter/worker.py``` script.

<br>

> [!NOTE]  
> Logging level.
Controlling logging level is done via ```--llevel:[LEVEL]``` type argument. e.g. to set the worker_logger's level at ```DEBUG``` run like this.
```bash
    python main.py --run Worker1 --llevel:DEBUG
```
