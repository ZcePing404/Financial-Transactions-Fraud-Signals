import os
from storage.neo4j_repository import Neo4jRepository

class Neo4jReportStarter:
    def __init__(self, repo: Neo4jRepository):
        self.repo = repo

    def clear_screen(self):
        os.system('cls' if os.name == 'nt' else 'clear')

    def display_menu_loop(self):
        while True:
            self.clear_screen()
            input("Invalid choice. Press Enter to try again...")

    def show_a_report(self):
        return 0

    def show_b_report(self):
        return 0
    
    def show_c_report(self):
        return 0
    
    