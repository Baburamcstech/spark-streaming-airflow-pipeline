# Update package list
sudo apt update

# Install Java (required for Spark)
sudo apt install openjdk-11-jdk -y

# Download and extract Spark (use the same version as in the project)
wget https://downloads.apache.org/spark/spark-3.5.5/spark-3.5.5-bin-hadoop3.tgz
tar -xvzf spark-3.5.5-bin-hadoop3.tgz
mv spark-3.5.5-bin-hadoop3 ~/spark

# Set Spark environment variables
echo "export SPARK_HOME=~/spark" >> ~/.bashrc
echo "export PATH=$SPARK_HOME/bin:$PATH" >> ~/.bashrc
source ~/.bashrc

# Verify Spark installation
spark-shell --version