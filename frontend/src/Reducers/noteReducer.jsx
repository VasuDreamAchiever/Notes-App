
const noteReducer = (state, action) => {
    console.log("Reducer called with action:", action);
    switch (action.type) {
        case "SET_NOTES":
            return {
                ...state,
                note: action.payload,
            };

        case "SET_TRASH":
            return {
                ...state,
                deletedNotes: action.payload,
            };

        case "ADD_NOTE":
            return {
                ...state,
                note: [...state.note, action.payload],
            };

        case "ARCHIVE_NOTE":
            return {
                ...state,
                note: state.note.map((node) => node.id === action.payload ? { ...node, isArchived: !node.isArchived } : node),
            };

        case "PIN_NOTE":
            return {
                ...state,
                note: state.note.map((node) => node.id === action.payload ? { ...node, isPinned: !node.isPinned } : node),
            };

        case "RESTORE_NOTE": {
            const restoredNote = state.deletedNotes.find(
                (note) => note.id === action.payload
            );
            return {
                ...state,
                deletedNotes: state.deletedNotes.filter((node) => node.id !== action.payload),
                note: restoredNote ? [...state.note, restoredNote] : state.note,
            };
        }

        case "DELETE_NOTE": {
            const deletedNode = state.note.find(
                (note) => note.id === action.payload
            );
            return {
                ...state,
                note: state.note.filter((node) => node.id !== action.payload),
                deletedNotes: deletedNode ? [...state.deletedNotes, deletedNode] : state.deletedNotes,
            };
        }

        case "DELETE_PERMANENTLY":
            return {
                ...state,
                deletedNotes: state.deletedNotes.filter((node) => node.id !== action.payload),
            };

        default:
            return state;
    }
};

export default noteReducer;