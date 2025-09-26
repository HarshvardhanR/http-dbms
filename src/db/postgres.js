import pkg from "pg";
const { Pool } = pkg;

const pool = new Pool({
  connectionString: process.env.POSTGRES_URL || "postgres://postgres:postgres@localhost:5432/dbms",
});

pool.on("connect", () => console.log("Connected to Postgres"));

export default pool;
