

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
  ├─ run.py             # submits tasks to Driver  
  ├─ input [*]          # pushed to git (just for ease testing on Causal Foundry side)
  ├─ intermediate       # created by run.py
  ├─ output             # created by run.py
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

        python counter

or

        textcounter path/to/file1.txt path/to/file2.txt ...


## Repository Structure

```
add repo structure
```

