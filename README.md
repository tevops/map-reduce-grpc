

# CAUSAL FOUNDRY COUNTER
Performs a distributed map-reduce program to solve the word count problem on
your local machine
## Installation
Just run
```bash
pip install git+ssh://git@github.com/[this repo]
```


## Repository structure
````

./ 
  ├─ counter/
  │  ├─ server/
  │  │  ├─ *pb2*.py     # generated via grpcio
  │  │  └─ *.proto/     # source for grpcio
  │  ├─ utils/          # logging, constants, file-handling, misc utils
  │  ├─ driver.py       # implements startDriver(), mapTasks(), reduceTasks()  methods
  │  └─ worker.py       # implements Worker. setDriverPort, map() and .reduc() methods
  ├─ main.py             # submits tasks to Driver  
  ├─ input [*]          # pushed to git (just for ease testing on Causal Foundry side)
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
```Driver``` divides the total work as tasks to ```Worker```s. 
There are two types of taks ```map``` and ```reduce```. At mapping the 
input files are divided into equal intermediate files among available ```Worker```s

## Usage
Starting a worker

> [NOTE]  
> It was developed using python3.8 hence make sure have the following setup if you are on a Linux machine.
```bash
    python -m venv venv
    source venv/bin/activate
    pip install -r requirements.txt
    export PYTHONPATH=.
```

```config.ini``` file has timeout and port values for  ```Driver``` and ```Worker``` classes set. To add a worker 
copy one of the current workers and edit. Optionos under ```Manager``` key define the reduce and map tasks.

A sample entry in ```config.ini```:
```ini
[Driver]
port = 4000
timeout = 60
```


Starting a server is simply:
```bash
    python main.py --run Worker1
```
* (or any Worker defined in config.ini)
or
```bash
    python main.py --run Driver
```

Finally, applying wordcount:
```bash
    python main.py --input_file input_files/
```
and as per config.ini 2 map and 2 reduce operations will be performed.
```ini
[Manager] # while values are editable, keys are sacred
noOfReducers = 2
noOfMappers = 2

```

