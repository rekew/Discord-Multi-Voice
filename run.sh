#!/bin/bash

# Colors
GREEN='\033[1;32m'
YELLOW='\033[1;33m'
RED='\033[1;31m'
NC='\033[0m' # No Color

echo -e "${GREEN}=== SMART LAUNCHER V2 (RedHat Optimized) ===${NC}"

# 1. Find the project folder
cd "$(dirname "$0")"

# 2. Check Python
if ! command -v python3 &> /dev/null; then
    echo -e "${RED}[Error] Python3 is not installed!${NC}"
    exit 1
fi

# Print version for debug
python3 --version

# 3. Setup Venv
VENV_DIR=".venv"

if [ ! -d "$VENV_DIR" ]; then
    echo -e "${YELLOW}[!] Creating a new venv...${NC}"
    
    # Try standard venv creation with Pip
    python3 -m venv "$VENV_DIR"
    
    if [ $? -ne 0 ]; then
        echo -e "${RED}[Error] Could not create the venv. Please check your Python installation.${NC}"
        # Fallback suggestion for RedHat/CentOS/Fedora
        echo -e "${YELLOW}Hint: sudo dnf install python3-pip python3-devel${NC}"
        exit 1
    fi
    
    echo -e "${GREEN}[v] venv created.${NC}"
else
    echo -e "${GREEN}[v] Using the existing venv.${NC}"
fi

# Install dependencies when missing, after a failed install, or when requirements.txt changed
STAMP="$VENV_DIR/.requirements-installed"
if [ ! -f "$STAMP" ] || [ "requirements.txt" -nt "$STAMP" ]; then
    if [ -f "requirements.txt" ]; then
        echo -e "${YELLOW}[*] Installing packages...${NC}"
        ./$VENV_DIR/bin/pip install --upgrade pip
        ./$VENV_DIR/bin/pip install -r requirements.txt
        
        if [ $? -ne 0 ]; then
             echo -e "${RED}[!] Installing packages failed.${NC}"
             exit 1
        fi
        touch "$STAMP"
        echo -e "${GREEN}[v] Installation complete!${NC}"
    else
        echo -e "${RED}[!] requirements.txt not found${NC}"
        exit 1
    fi
fi

# 4. Run Dashboard
echo -e "${GREEN}[*] Starting the bot...${NC}"
echo "------------------------------------------------"

./$VENV_DIR/bin/python3 dashboard.py

EXIT_CODE=$?

echo "------------------------------------------------"
if [ $EXIT_CODE -ne 0 ]; then
    echo -e "${RED}[!] The bot stopped with an error (code: $EXIT_CODE).${NC}"
else
    echo -e "${GREEN}[!] The bot stopped.${NC}"
fi
