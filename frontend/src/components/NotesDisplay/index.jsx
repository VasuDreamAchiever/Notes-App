import { useNote } from "../../contexts/notesContext";
import { useEffect, useState } from "react";
import { useAuth } from "../../contexts/AuthContext";

export default function NotesDisplay() {
  const {
    note,
    toggleArchive,
    togglePin,
    toggleTrash,
    duplicateNote,
    getNoteById,
  } = useNote();
  const [selectedNote, setSelectedNote] = useState(null);
  const [detailsError, setDetailsError] = useState("");

  const { email, setEmail } = useAuth();
  console.log(email);

  useEffect(() => {
    setEmail("vasu");
  }, [setEmail]);

  const activeNotes = note.filter((n) => !n.isArchived);

  const showNoteDetails = async (id) => {
    setDetailsError("");
    try {
      setSelectedNote(await getNoteById(id));
    } catch (error) {
      console.error("Error fetching note details:", error);
      setDetailsError("Could not load note details. Check the backend logs.");
    }
  };

  return (
    <>
      {activeNotes.map(({ id, title, descrip, isArchived, isPinned }) => (
        <div
          key={id}
          className="bg-gray-50 w-md m-3 grid shadow-inner p-5 rounded-2xl shadow-md hover:shadow-xl transition-all duration-300 ease-in-out hover:scale-[1.02]"
        >
          {/* Header */}
          <div className="flex items-center justify-between">
            <h2 className="text-lg font-semibold">{title}</h2>
            <span
              className={`material-symbols-outlined cursor-pointer transition-transform duration-300 hover:rotate-12 ${
                isPinned ? "text-blue-500 fill-1 font-bold" : "text-gray-400"
              }`}
              onClick={() => togglePin(id)}
            >
              keep
            </span>
            <button
              className="material-symbols-outlined text-gray-500 hover:text-blue-500"
              type="button"
              title="View note details"
              aria-label={`View details for ${title || "untitled note"}`}
              onClick={() => showNoteDetails(id)}
            >
              info
            </button>
          </div>

          <hr className="my-3" />

          {/* Description */}
          <p className="text-gray-700 leading-relaxed">{descrip}</p>

          {/* Action Icons */}
          <div className="flex justify-end gap-5 mt-4">
            <button
              className="material-symbols-outlined text-gray-500 hover:text-blue-500"
              type="button"
              title="Duplicate note"
              aria-label={`Duplicate ${title || "untitled note"}`}
              onClick={() => duplicateNote(id)}
            >
              content_copy
            </button>
            <span
              className={`material-symbols-outlined cursor-pointer hover:text-blue-500 
                     transition-transform duration-300 hover:rotate-180 ${
                       isArchived ? "text-green-500 font-bold" : "text-gray-500"
                     }`}
              onClick={() => toggleArchive(id)}
            >
              archive
            </span>
            <span
              className="material-symbols-outlined text-gray-500 cursor-pointer hover:text-red-500 
                     transition-transform duration-300 hover:scale-125 hover:-rotate-6"
              onClick={() => toggleTrash(id)}
            >
              delete
            </span>
          </div>
        </div>
      ))}
      {detailsError && (
        <p className="m-4 text-sm text-red-600" role="alert">
          {detailsError}
        </p>
      )}
      {selectedNote && (
        <div
          className="fixed inset-0 z-50 flex items-center justify-center bg-black/40 p-4"
          role="presentation"
          onClick={() => setSelectedNote(null)}
        >
          <section
            className="w-full max-w-lg rounded-2xl bg-white p-6 shadow-xl"
            role="dialog"
            aria-modal="true"
            aria-labelledby="note-detail-title"
            onClick={(event) => event.stopPropagation()}
          >
            <div className="flex items-start justify-between gap-4">
              <h2 id="note-detail-title" className="text-xl font-semibold">
                {selectedNote.note.title || "Untitled note"}
              </h2>
              <button
                type="button"
                className="rounded-lg border px-3 py-1 hover:bg-gray-100"
                onClick={() => setSelectedNote(null)}
              >
                Close
              </button>
            </div>
            <p className="mt-4 whitespace-pre-wrap text-gray-700">
              {selectedNote.note.descrip}
            </p>
            <p className="mt-5 text-xs text-gray-500">
              Fetched by instance: {selectedNote.handledBy}
            </p>
          </section>
        </div>
      )}
    </>
  );
}
