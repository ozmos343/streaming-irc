@echo off
title Streaming IRC Daemon
echo Starting Streaming IRC Daemon on port 6667 (Web Inspector on http://localhost:8080)...
python daemon.py --port 6667 --web-port 8080 --maxline 2048
pause
