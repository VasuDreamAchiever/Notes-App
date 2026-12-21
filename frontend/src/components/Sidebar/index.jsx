import { NavLink } from "react-router-dom";

const Sidebar = () => {
  const getStyles = ({ isActive }) => {
    const activeClassStyles =
      "flex items-center gap-2 rounded-r-full px-4 py-2 font-semibold text-gray-700 hover:bg-blue-400 hover:text-white";

    return isActive
      ? `${activeClassStyles} bg-blue-400 text-white`
      : activeClassStyles;
  };

  return (
    <aside className="sidebar flex min-h-screen w-48 shrink-0 flex-col gap-3 bg-gray-100 p-4">
      <NavLink to="/" end className={getStyles}>
        <span className="material-symbols-outlined">description</span>
        <span>Notes</span>
      </NavLink>
      <NavLink to="/employees" className={getStyles}>
        <span className="material-symbols-outlined">groups</span>
        <span>Employees</span>
      </NavLink>

      <div className="mx-3 my-2 border-t border-gray-300" />
      <NavLink to="/archive" className={getStyles}>
        <span className="material-symbols-outlined">archive</span>
        <span>Archive</span>
      </NavLink>
      <NavLink to="/important" className={getStyles}>
        <span className="material-symbols-outlined">priority_high</span>
        <span>Important</span>
      </NavLink>
      <NavLink to="/bin" className={getStyles}>
        <span className="material-symbols-outlined">restore_from_trash</span>
        <span>Bin</span>
      </NavLink>
    </aside>
  );
};

export default Sidebar;
