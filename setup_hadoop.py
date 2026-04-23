import os
import urllib.request
import sys

hadoop_dir = os.path.join(os.getcwd(), 'hadoop')
hadoop_bin_dir = os.path.join(hadoop_dir, 'bin')
os.makedirs(hadoop_bin_dir, exist_ok=True)

winutils_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/winutils.exe"
hadoop_dll_url = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.5/bin/hadoop.dll"

try:
    print(f"Downloading winutils.exe to {hadoop_bin_dir}...")
    urllib.request.urlretrieve(winutils_url, os.path.join(hadoop_bin_dir, 'winutils.exe'))
    
    print(f"Downloading hadoop.dll to {hadoop_bin_dir}...")
    urllib.request.urlretrieve(hadoop_dll_url, os.path.join(hadoop_bin_dir, 'hadoop.dll'))
    
    print("Download complete. Hadoop home configured at:", hadoop_dir)
except Exception as e:
    print("Failed to download:", e)
    sys.exit(1)
