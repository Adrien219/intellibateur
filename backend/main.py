#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Système de contrôle IntelliBateur - Version 2.1
Backend principal avec gestion avancée des modes et contrôle IA
Corrigé pour les problèmes de connexion
"""

import asyncio
import json
import logging
import queue
import serial
import threading
import time
import websockets
import sys
from datetime import datetime
from typing import Dict, Set, Any, Tuple

# Configuration
SERIAL_PORT = "COM7"
BAUD_RATE = 115200
WS_PORT = 8765
LOG_FILE = "system.log"
RECONNECT_DELAY = 3  # seconds

# Initialisation logging
logging.basicConfig(
    level=logging.DEBUG,  # Niveau DEBUG pour plus d'informations
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler(LOG_FILE),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger("IntelliBateur")

class SerialManager:
    """Gestion de la communication série avec l'Arduino"""
    def __init__(self, port: str, baud_rate: int):
        self.port = port
        self.baud_rate = baud_rate
        self.ser = None
        self.running = False
        self.read_thread = None
        self.command_queue = queue.Queue()
        self.data_queue = queue.Queue()
        self.lock = threading.Lock()
        self.last_command_time = 0
        self.command_delay = 0.5  # Délai minimum entre les commandes (s)

    def start(self) -> None:
        """Démarrer la connexion série et le thread de lecture"""
        self.running = True
        self.connect_serial()
        self.read_thread = threading.Thread(target=self.read_loop, daemon=True)
        self.read_thread.start()
        threading.Thread(target=self.write_loop, daemon=True).start()

    def connect_serial(self) -> None:
        """Établir la connexion série avec délai progressif"""
        attempt = 0
        while self.running:
            try:
                self.ser = serial.Serial(
                    self.port,
                    self.baud_rate,
                    timeout=1
                )
                logger.info(f"Connecté au port série: {self.port}")
                attempt = 0  # Réinitialiser le compteur
                return
            except Exception as e:
                attempt += 1
                delay = min(RECONNECT_DELAY * attempt, 30)  # Délai progressif max 30s
                logger.error(f"Erreur connexion série ({attempt}): {e}. Reconnexion dans {delay}s...")
                time.sleep(delay)

    def read_loop(self) -> None:
        """Boucle de lecture des données série"""
        while self.running:
            try:
                if self.ser and self.ser.in_waiting:
                    line = self.ser.readline().decode('utf-8', errors='ignore').strip()
                    if self.is_valid_data(line):
                        try:
                            data = json.loads(line)
                            self.data_queue.put(data)
                        except json.JSONDecodeError:
                            logger.warning(f"JSON invalide: {line}")
            except Exception as e:
                logger.error(f"Erreur lecture série: {e}")
                self.handle_serial_error()
            time.sleep(0.01)

    def write_loop(self) -> None:
        """Boucle d'écriture des commandes"""
        while self.running:
            try:
                command = self.command_queue.get(timeout=0.1)
                
                # Respecter le délai minimum entre les commandes
                current_time = time.time()
                elapsed = current_time - self.last_command_time
                if elapsed < self.command_delay:
                    time.sleep(self.command_delay - elapsed)
                
                if self.ser:
                    with self.lock:
                        cmd_str = json.dumps(command) + "\n"
                        self.ser.write(cmd_str.encode('utf-8'))
                        self.last_command_time = time.time()
                        logger.info(f"Commande envoyée: {cmd_str.strip()}")
            except queue.Empty:
                pass
            except Exception as e:
                logger.error(f"Erreur envoi commande: {e}")

    def handle_serial_error(self) -> None:
        """Gérer les erreurs série"""
        if self.ser:
            try:
                self.ser.close()
            except:
                pass
        self.connect_serial()

    @staticmethod
    def is_valid_data(line: str) -> bool:
        """Valider les données reçues avec vérification JSON"""
        try:
            json.loads(line)
            return True
        except json.JSONDecodeError:
            return False

    def send_command(self, command: Dict[str, Any]) -> None:
        """Envoyer une commande à l'Arduino"""
        self.command_queue.put(command)

    def stop(self) -> None:
        """Arrêter la communication série"""
        self.running = False
        if self.ser and self.ser.is_open:
            self.ser.close()
        if self.read_thread:
            self.read_thread.join(timeout=1.0)

class WebSocketManager:
    """Gestion des connexions WebSocket"""
    def __init__(self, port: int):
        self.port = port
        self.clients: Set[websockets.WebSocketServerProtocol] = set()
        self.server = None
        self.incoming_messages = asyncio.Queue()  # File d'attente pour les messages entrants

    async def start(self) -> None:
        """Démarrer le serveur WebSocket"""
        self.server = await websockets.serve(
            self.handler,
            "0.0.0.0",  # Accepter les connexions distantes
            self.port,
            ping_interval=30,
            ping_timeout=60,
            close_timeout=60
        )
        logger.info(f"Serveur WebSocket démarré sur le port {self.port}")

    async def handler(self, websocket) -> None:
        """Gérer les connexions clients"""
        client_ip = websocket.remote_address[0] if websocket.remote_address else "unknown"
        logger.info(f"Connexion WebSocket ouverte: {client_ip}")
        self.clients.add(websocket)
        
        try:
            # Maintenir la connexion ouverte et écouter les messages
            async for message in websocket:
                logger.info(f"Message reçu de {client_ip}: {message}")
                # Ajouter le message à la file d'attente pour traitement
                await self.incoming_messages.put((message, websocket))
                
        except websockets.exceptions.ConnectionClosed as cc:
            logger.info(f"Connexion WebSocket fermée: {client_ip} (raison: {cc.reason})")
        except Exception as e:
            logger.error(f"Erreur WebSocket: {client_ip} - {type(e).__name__}: {e}")
        finally:
            if websocket in self.clients:
                self.clients.remove(websocket)
            logger.info(f"Client déconnecté: {client_ip}")

    async def broadcast(self, data: Dict[str, Any]) -> None:
        """Diffuser des données à tous les clients"""
        if not self.clients:
            return
            
        message = json.dumps({
            "type": "sensor_data",
            "data": data,
            "timestamp": datetime.now().isoformat()
        })
        
        for client in list(self.clients):
            try:
                await client.send(message)
            except:
                if client in self.clients:
                    self.clients.remove(client)

    async def send_notification(self, message: str, level: str = "info") -> None:
        """Envoyer une notification aux clients"""
        notification = {
            "type": "notification",
            "message": message,
            "level": level,
            "timestamp": datetime.now().isoformat()
        }
        
        for client in list(self.clients):
            try:
                await client.send(json.dumps(notification))
            except:
                if client in self.clients:
                    self.clients.remove(client)

    def stop(self) -> None:
        """Arrêter le serveur WebSocket"""
        if self.server:
            self.server.close()

class AIController:
    """Contrôleur IA pour la gestion automatique du système"""
    def __init__(self):
        self.target_temp = 37.0  # Température cible (°C)
        self.target_humidity = 60.0  # Humidité cible (%)
        self.last_control_time = 0
        self.control_interval = 5.0  # Intervalle entre les contrôles (s)
        
        # Seuils pour les actions
        self.temp_threshold = 0.5
        self.humidity_threshold = 3.0

    def compute_actions(self, sensor_data: Dict[str, Any]) -> Dict[str, Any]:
        """Calculer les actions nécessaires pour atteindre les valeurs cibles"""
        actions = {
            "vent": False,
            "chauffage": False,
            "humidification": False,
            "servo_angle": sensor_data.get("servo_angle", 90)
        }
        
        current_temp = sensor_data.get("temperature", self.target_temp)
        current_humidity = sensor_data.get("humidity", self.target_humidity)
        
        # Contrôle de température
        if current_temp > self.target_temp + self.temp_threshold:
            actions["vent"] = True
            actions["chauffage"] = False
        elif current_temp < self.target_temp - self.temp_threshold:
            actions["vent"] = False
            actions["chauffage"] = True
        
        # Contrôle d'humidité
        if current_humidity < self.target_humidity - self.humidity_threshold:
            actions["humidification"] = True
        
        # Ajustement du servo en fonction de la température
        # 0° = fermé, 180° = ouvert
        if current_temp > self.target_temp + 2:
            actions["servo_angle"] = 180  # Ouverture maximale
        elif current_temp > self.target_temp + 1:
            actions["servo_angle"] = 135  # Ouverture moyenne
        elif current_temp < self.target_temp - 2:
            actions["servo_angle"] = 0  # Fermeture complète
        elif current_temp < self.target_temp - 1:
            actions["servo_angle"] = 45  # Ouverture minimale
        
        return actions

class SystemBackend:
    """Système principal de contrôle avec gestion avancée des modes"""
    def __init__(self, serial_port: str, baud_rate: int, ws_port: int):
        self.serial = SerialManager(serial_port, baud_rate)
        self.websocket = WebSocketManager(ws_port)
        self.ai = AIController()
        self.latest_data = {}
        self.running = False
        
        # Gestion des modes
        self.modes = {
            "IA": 2,      # Priorité la plus haute
            "MANU": 1,     # Priorité moyenne
            "AUTO": 0      # Priorité la plus basse
        }
        self.current_mode = "IA"  # Mode par défaut au démarrage
        self.desired_mode = "IA"  # Mode demandé par l'utilisateur
        
        # Mode urgence
        self.emergency_mode = False
        self.emergency_timeout = 0
        
        # État de l'alimentation externe
        self.external_power = False

    async def run(self) -> None:
        """Démarrer le système"""
        self.running = True
        self.serial.start()
        
        # Démarrer le serveur WebSocket dans une tâche séparée
        websocket_task = asyncio.create_task(self.websocket.start())
        await asyncio.sleep(1)  # Laisser le temps au serveur de démarrer
        
        # Démarrer les autres tâches
        tasks = [
            asyncio.create_task(self.process_serial_data()),
            asyncio.create_task(self.handle_commands()),
            asyncio.create_task(self.emergency_monitor()),
            asyncio.create_task(self.mode_manager()),
            asyncio.create_task(self.ai_controller()),
            websocket_task  # Ajouter la tâche WebSocket
        ]
        
        await asyncio.gather(*tasks)

    async def process_serial_data(self) -> None:
        """Traiter les données série entrantes"""
        while self.running:
            try:
                data = self.serial.data_queue.get(timeout=0.1)
                self.latest_data = data
                
                # Mettre à jour l'état de l'alimentation externe
                if "external_power" in data:
                    self.external_power = data["external_power"]
                
                # Ajouter le mode actuel aux données
                data["system_mode"] = self.current_mode
                
                await self.websocket.broadcast(data)
                
            except queue.Empty:
                await asyncio.sleep(0.01)

    async def handle_commands(self) -> None:
        """Traiter les commandes des clients WebSocket"""
        while self.running:
            try:
                # Attendre un message de la file d'attente
                message, websocket = await self.websocket.incoming_messages.get()
                await self.process_command(message, websocket)
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(f"Erreur traitement commande: {e}")

    async def process_command(self, message: str, websocket) -> None:
        """Traiter une commande spécifique"""
        try:
            cmd_data = json.loads(message)
            command_type = cmd_data.get("type")
            
            if command_type == "control":
                # Commande manuelle - seulement en mode MANU
                if self.current_mode == "MANU":
                    control_cmd = {
                        "vent": cmd_data.get("vent", False),
                        "chauffage": cmd_data.get("chauffage", False),
                        "humidification": cmd_data.get("humidification", False)
                    }
                    if "servo_angle" in cmd_data:
                        control_cmd["servo_angle"] = cmd_data["servo_angle"]
                    
                    self.serial.send_command(control_cmd)
                    await self.websocket.send_notification(f"Commande manuelle: {control_cmd}", "info")
                else:
                    await self.websocket.send_notification("Commande manuelle ignorée (mode non MANU)", "warning")
            
            elif command_type == "set_mode":
                # Changer le mode désiré
                mode = cmd_data.get("mode")
                if mode in self.modes:
                    self.desired_mode = mode
                    await self.websocket.send_notification(f"Mode demandé changé: {mode}", "info")
                else:
                    logger.warning(f"Mode invalide: {mode}")
            
            elif command_type == "emergency":
                # Activer le mode urgence
                self.emergency_mode = True
                self.emergency_timeout = time.time() + 300
                await self.websocket.send_notification("Mode urgence activé!", "warning")
            
            elif command_type == "calibrate":
                # Commande de calibration
                self.serial.send_command({"calibrate": True})
                await self.websocket.send_notification("Calibration démarrée", "info")
            
            elif command_type == "set_targets":
                # Définir les cibles pour l'IA
                if "temperature" in cmd_data:
                    self.ai.target_temp = cmd_data["temperature"]
                if "humidity" in cmd_data:
                    self.ai.target_humidity = cmd_data["humidity"]
                await self.websocket.send_notification(
                    f"Cibles mises à jour: {self.ai.target_temp}°C, {self.ai.target_humidity}%", 
                    "success"
                )
                
        except json.JSONDecodeError:
            logger.error("Commande JSON invalide")

    async def emergency_monitor(self) -> None:
        """Surveiller le mode d'urgence"""
        while self.running:
            if self.emergency_mode and time.time() > self.emergency_timeout:
                self.emergency_mode = False
                await self.websocket.send_notification("Mode urgence désactivé", "info")
            await asyncio.sleep(1)

    async def mode_manager(self) -> None:
        """Gérer les priorités entre les différents modes"""
        while self.running:
            try:
                # Logique de priorité des modes
                if self.emergency_mode:
                    # Mode urgence: priorité absolue
                    new_mode = "MANU"
                elif self.desired_mode == "IA":
                    # Mode IA: priorité haute
                    new_mode = "IA"
                elif self.desired_mode == "AUTO" and self.external_power:
                    # Mode automatique: seulement si alimentation externe
                    new_mode = "AUTO"
                else:
                    # Mode manuel par défaut
                    new_mode = "MANU"
                
                # Appliquer le changement de mode si nécessaire
                if new_mode != self.current_mode:
                    self.current_mode = new_mode
                    self.serial.send_command({"mode": self.current_mode})
                    await self.websocket.send_notification(
                        f"Mode actuel changé: {self.current_mode}", 
                        "success"
                    )
                    logger.info(f"Changement de mode: {self.current_mode}")
                
                await asyncio.sleep(1)
            except Exception as e:
                logger.error(f"Erreur gestionnaire de mode: {e}")
                await asyncio.sleep(5)

    async def ai_controller(self) -> None:
        """Contrôle IA pour ajuster automatiquement le système"""
        while self.running:
            try:
                # Ne fonctionne qu'en mode IA
                if self.current_mode == "IA" and self.latest_data:
                    # Calculer les actions nécessaires
                    actions = self.ai.compute_actions(self.latest_data)
                    
                    # Envoyer les commandes à l'Arduino
                    self.serial.send_command(actions)
                    
                    # Journaliser les actions
                    logger.info(f"Commande IA: {actions}")
                
                await asyncio.sleep(2)  # Contrôle toutes les 2 secondes
            except Exception as e:
                logger.error(f"Erreur contrôleur IA: {e}")
                await asyncio.sleep(5)

    def stop(self) -> None:
        """Arrêter le système proprement"""
        self.running = False
        self.serial.stop()
        self.websocket.stop()

async def main(serial_port: str, baud_rate: int, ws_port: int) -> None:
    """Point d'entrée principal"""
    system = SystemBackend(serial_port, baud_rate, ws_port)
    try:
        await system.run()
    except asyncio.CancelledError:
        logger.info("Arrêt demandé")
    except Exception as e:
        logger.critical(f"Erreur critique: {e}", exc_info=True)
    finally:
        system.stop()

if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Système de contrôle IntelliBateur")
    parser.add_argument("--serial", default=SERIAL_PORT, help="Port série Arduino")
    parser.add_argument("--baud", type=int, default=BAUD_RATE, help="Baud rate")
    parser.add_argument("--ws-port", type=int, default=WS_PORT, help="Port WebSocket")
    args = parser.parse_args()
    
    # Configuration de la boucle d'événements
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    try:
        loop.run_until_complete(main(args.serial, args.baud, args.ws_port))
    except KeyboardInterrupt:
        logger.info("Arrêt du système par l'utilisateur")
    except Exception as e:
        logger.error(f"Erreur système: {e}", exc_info=True)
    finally:
        loop.close()
        sys.exit(0)