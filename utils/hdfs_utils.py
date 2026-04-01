import os
from hdfs import InsecureClient

from utils.config.hdfs_config import *

class HDFSClientManager:
    def __init__(self, webHDFS_url=HDFS_WEB_URL, hdfs_base_url=HDFS_BASE_URL, hdfs_user=HDFS_USER):
        self.webHDFS_url = webHDFS_url
        self.hdfs_base_url = hdfs_base_url
        self.hdfs_user = hdfs_user
        self.client = None

    def get_or_create_client(self, hdfs_directory=None):
        if self.client is None:
            self.client = InsecureClient(self.webHDFS_url, user=self.hdfs_user)

        if hdfs_directory:
            self.client.makedirs(hdfs_directory)
            
        return self.client

    def get_hdfs_url(self, output_dir):
        user_dir = os.path.join(self.hdfs_base_url, self.hdfs_user)
        return os.path.join(user_dir, output_dir)
    
hdfs_manager = HDFSClientManager()