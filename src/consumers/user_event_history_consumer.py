"""
Kafka Historical User Event Consumer (Event Sourcing)
SPDX-License-Identifier: LGPL-3.0-or-later
Auteurs : Gabriel C. Ullmann, Fabio Petrillo, 2025
"""

import json
import os
from logger import Logger
from typing import Optional
from kafka import KafkaConsumer
from handlers.handler_registry import HandlerRegistry

class UserEventHistoryConsumer:
    """A consumer that starts reading Kafka events from the earliest point from a given topic"""
    
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str,
        group_id: str,
        registry: HandlerRegistry
    ):
        # TODO: définir les paramètres corrects
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.group_id = group_id
        self.registry = registry
        self.auto_offset_reset = "earliest"
        self.consumer_timeout_ms = 5000
        self.consumer: Optional[KafkaConsumer] = None
        self.logger = Logger.get_instance("UserEventHistoryConsumer")
    
    def start(self) -> None:
        """Start consuming messages from Kafka"""
        self.logger.info(f"Démarrer un consommateur : {self.group_id}")
        events = []
        try:
            # TODO: implémentation basée sur UserEventConsumer
            # TODO: enregistrez les événements dans un fichier JSON
            self.consumer =  KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset=self.auto_offset_reset,
                consumer_timeout_ms=self.consumer_timeout_ms,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),  
                enable_auto_commit=False
            )
            for message in self.consumer:
                events.append(message.value)
                self.logger.info(f"Événement reçu : {message.value}")

            os.makedirs("output", exist_ok=True)
            filename = f"output/user_events_history_{self.group_id}.json"
            with open(filename, "w", encoding="utf-8") as f:
                f.write(json.dumps(events, ensure_ascii=False, indent=2))
            
            self.logger.info(f"{len(events)} événements historiques enregistrés dans {filename}")
        
        except Exception as e:
            self.logger.error(f"Erreur: {e}", exc_info=True)
        finally:
            self.stop()

    def stop(self) -> None:
        """Stop the consumer gracefully"""
        if self.consumer:
            self.consumer.close()
            self.logger.info("Arrêter le consommateur!")