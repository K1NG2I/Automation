import uvicorn


if __name__ == "__main__":
    uvicorn.run("server_agent:app", host="0.0.0.0", port=7080)
