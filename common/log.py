import logging
import os

SERVICE = os.environ.get("SERVICE_NAME", "service")
logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{SERVICE}] %(message)s", datefmt="%H:%M:%S")
logging.getLogger("aiokafka").setLevel(logging.CRITICAL)
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger(SERVICE)

GREEN, CYAN, YELLOW, RED, RESET = "\033[32m", "\033[36m", "\033[33m", "\033[31m", "\033[0m"


def pub(text):
    log.info(f"{GREEN}PUBLISH {text}{RESET}")


def sub(text):
    log.info(f"{CYAN}CONSUME {text}{RESET}")


def db(text):
    log.info(f"{YELLOW}DB      {text}{RESET}")


def err(text):
    log.error(f"{RED}{text}{RESET}")
