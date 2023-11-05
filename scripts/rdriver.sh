echo "RECREATING DRIVER GRPC FILES"
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. counter/grpc_files/driver.proto
echo "FINISHED"