import { createContext, useContext, useState } from "react";

// create Context

export const AuthContext = createContext(null);

//provider

const AuthProvider = ({ children }) => {
  const [email, setEmail] = useState("");

  return (
    <AuthContext.Provider value={{ email, setEmail }}>
      {children}
    </AuthContext.Provider>
  );
};

export const useAuth = () => useContext(AuthContext);

export default AuthProvider;
