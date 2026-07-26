import pymysql
import os
from dotenv import load_dotenv

load_dotenv()

print("Connecting to MySQL Docker container...")
try:
    # Connect without specifying database first so we can create it if needed
    conn = pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", 3307)),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", "")
    )
    cursor = conn.cursor()
    
    print("Executing database_setup.sql...")
    with open('database_setup.sql', 'r') as file:
        sql_script = file.read()
        
        # Split by semicolon and execute one by one
        sql_commands = sql_script.split(';')
        for command in sql_commands:
            if command.strip():
                cursor.execute(command)
                
    conn.commit()
    conn.close()
    print("Database initialized successfully!")
except Exception as e:
    print(f"Error: {e}")
