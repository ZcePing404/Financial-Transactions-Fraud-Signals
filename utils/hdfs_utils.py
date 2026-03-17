from hdfs import InsecureClient

class HDFSClientManager:
    def __init__(self, hdfs_url="http://localhost:9870", hdfs_user="student"):
        self.hdfs_url = hdfs_url
        self.hdfs_user = hdfs_user
        self.client = None

    def get_or_create_client(self, hdfs_directory=None):
        if self.client is None:
            self.client = InsecureClient(self.hdfs_url, user=self.hdfs_user)

        if hdfs_directory:
            self.client.makedirs(hdfs_directory)
            
        return self.client
    
hdfs_manager = HDFSClientManager()