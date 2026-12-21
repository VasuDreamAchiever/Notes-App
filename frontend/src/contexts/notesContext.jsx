import { useContext, createContext, useReducer, useEffect } from "react";
import noteReducer from "../Reducers/noteReducer";
import axios from "axios";

const NoteContext = createContext();

const API_BASE_URL = "/api/notes";

const NoteProvider = ({ children }) => {
  const initialNoteState = {
    note: [],
    deletedNotes: [],
  };

  const [{ note, deletedNotes }, dispatchNote] = useReducer(
    noteReducer,
    initialNoteState,
  );

  const fetchNotes = async () => {
    try {
      const response = await axios.get(API_BASE_URL);
      dispatchNote({ type: "SET_NOTES", payload: response.data });
      return true;
    } catch (err) {
      console.error("Error fetching notes:", err);
      return false;
    }
  };

  const searchNotes = async (query) => {
    try {
      const response = await axios.get(`${API_BASE_URL}/search`, {
        params: { q: query },
      });
      dispatchNote({ type: "SET_NOTES", payload: response.data });
      return true;
    } catch (err) {
      console.error("Error searching notes:", err);
      return false;
    }
  };

  const getNoteById = async (id) => {
    const response = await axios.get(`${API_BASE_URL}/${id}`);
    return {
      note: response.data,
      handledBy: response.headers["x-handled-by"] || "unknown instance",
    };
  };

  const fetchTrash = async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/trash`);
      dispatchNote({ type: "SET_TRASH", payload: response.data });
    } catch (err) {
      console.error("Error fetching trash notes:", err);
    }
  };

  useEffect(() => {
    fetchNotes();
    fetchTrash();
  }, []);

  const addNote = async (title, descrip) => {
    try {
      const response = await axios.post(API_BASE_URL, { title, descrip });
      dispatchNote({ type: "ADD_NOTE", payload: response.data });
      return true;
    } catch (err) {
      console.error("Error adding note:", err);
      return false;
    }
  };

  const duplicateNote = async (id) => {
    try {
      const response = await axios.post(`${API_BASE_URL}/${id}/duplicate`);
      dispatchNote({ type: "ADD_NOTE", payload: response.data });
      return true;
    } catch (err) {
      console.error("Error duplicating note:", err);
      return false;
    }
  };

  const toggleArchive = async (id) => {
    try {
      await axios.patch(`${API_BASE_URL}/${id}/archive`);
      dispatchNote({ type: "ARCHIVE_NOTE", payload: id });
    } catch (err) {
      console.error("Error toggling archive:", err);
    }
  };

  const togglePin = async (id) => {
    try {
      await axios.patch(`${API_BASE_URL}/${id}/pin`);
      dispatchNote({ type: "PIN_NOTE", payload: id });
    } catch (err) {
      console.error("Error toggling pin:", err);
    }
  };

  const toggleTrash = async (id, isFromDeletedPage = false) => {
    try {
      await axios.patch(`${API_BASE_URL}/${id}/trash`);
      if (isFromDeletedPage) {
        dispatchNote({ type: "RESTORE_NOTE", payload: id });
      } else {
        dispatchNote({ type: "DELETE_NOTE", payload: id });
      }
    } catch (err) {
      console.error("Error toggling trash:", err);
    }
  };

  const deletePermanently = async (id) => {
    try {
      await axios.delete(`${API_BASE_URL}/${id}`);
      dispatchNote({ type: "DELETE_PERMANENTLY", payload: id });
    } catch (err) {
      console.error("Error deleting note permanently:", err);
    }
  };

  return (
    <NoteContext.Provider
      value={{
        note,
        deletedNotes,
        dispatchNote,
        fetchNotes,
        searchNotes,
        getNoteById,
        addNote,
        duplicateNote,
        toggleArchive,
        togglePin,
        toggleTrash,
        deletePermanently,
      }}
    >
      {children}
    </NoteContext.Provider>
  );
};

const useNote = () => useContext(NoteContext);

export { NoteProvider, useNote };
