# Run on the HOST PC:  python3 udp_listener.py
# Prints every JSON packet that telemetry_client sends from the QNX VM.
import socket

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
s.bind(("0.0.0.0", 5005))
print("listening on UDP 5005 ...")
while True:
    data, addr = s.recvfrom(2048)
    print(addr[0], data.decode())