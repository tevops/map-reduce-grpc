echo "RECREATING WORKER GRPC"
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. counter/server/worker.proto
echo "FINISHED"