"""
Locustfile for load testing store_manager.py
SPDX - License - Identifier: LGPL - 3.0 - or -later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""
import random
from locust import HttpUser, task, between
import uuid

class FlaskAPIUser(HttpUser):
    """Test de charge sur la création et la suppression d'utilisateurs"""

    wait_time = between(1, 3)
    def on_start(self):
        self.created_ids = []

    @task(2)
    def create_user(self):
        """Créer un utilisateur"""
        payload = {
            "name": f"User {random.randint(1, 10000)}",
            "email":  f"user-{uuid.uuid4().hex}@example.com",
            "user_type_id": random.randint(1, 3)
        }
        response = self.client.post("/users", json=payload)
        if response.status_code == 201:
            user_id = response.json().get("user_id")
            self.created_ids.append(user_id)
        else:
            print(f"Échec de la création de l'utilisateur: {response.status_code}")


    @task(1)
    def delete_user(self):
        """Supprimer un utilisateur"""
        if self.created_ids:
            user_id = self.created_ids.pop()
            response = self.client.delete(f"/users/{user_id}", name="/users/[id]")
            if response.status_code != 200:
                print(f"Échec de la suppression de l'utilisateur: {response.status_code}")

