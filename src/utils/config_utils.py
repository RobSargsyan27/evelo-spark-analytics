from configparser import ConfigParser
from pathlib import Path
import os

spark_home = "/opt/homebrew/opt/apache-spark/libexec"
hadoop_home = "/opt/homebrew/opt/hadoop/libexec"
java_home = "/Users/robertsargsyan/Library/Java/JavaVirtualMachines/openjdk-21.0.2/Contents/Home"
config_path = Path(__file__).resolve().parent.parent.parent/'config.ini'

config = ConfigParser()
config.read(config_path)
cn = 'default'


def setup_environment():
    os.environ['PYSPARK_PYTHON'] = '/usr/local/bin/python3.11'
    os.environ['PYSPARK_DRIVER_PYTHON'] = '/usr/local/bin/python3.11'
    os.environ["SPARK_HOME"] = spark_home
    os.environ["HADOOP_HOME"] = hadoop_home
    os.environ["PYSPARK_HADOOP_VERSION"] ="3"
    os.environ["JAVA_HOME"] = java_home + os.sep
    pathlist = [spark_home + os.sep + "bin", hadoop_home + os.sep +  "bin", java_home + os.sep + "bin"]
    os.environ["PATH"] += os.pathsep + os.pathsep.join(pathlist)


def list_environment():
    for key, value in os.environ.items():
        print(f'{key}: {value}')


def get_property(property_name):
  return config.get(cn, property_name)


def set_connection_profile(connection_name):
    global cn
    cn = connection_name