"""
RUSTEC WMS - Cloud WSGI Entrypoint
Imports the core application from client_app.py
"""
import os
import sys

# Ensure root dir is in sys.path
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

from client_app import app

if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5001))
    app.run(host='0.0.0.0', port=port)
