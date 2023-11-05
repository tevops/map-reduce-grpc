echo "RECREATING DRIVER GRPC FILES"
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. counter/server/driver.proto
echo "FINISHED"