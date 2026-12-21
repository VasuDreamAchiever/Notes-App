import { useCallback, useEffect, useMemo, useState } from "react";
import axios from "axios";

const API_BASE_URL = "/api/employees";
const EMPTY_FORM = {
  name: "",
  email: "",
  department: "",
  jobTitle: "",
};

function getErrorMessage(error, fallback) {
  return error.response?.data?.message || fallback;
}

export default function Employees() {
  const [employees, setEmployees] = useState([]);
  const [summary, setSummary] = useState(null);
  const [form, setForm] = useState(EMPTY_FORM);
  const [editingId, setEditingId] = useState(null);
  const [editingVersion, setEditingVersion] = useState(null);
  const [search, setSearch] = useState("");
  const [loading, setLoading] = useState(true);
  const [saving, setSaving] = useState(false);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");

  const loadEmployees = useCallback(async () => {
    setLoading(true);
    setError("");
    try {
      const response = await axios.get(API_BASE_URL);
      setEmployees(response.data);
    } catch (requestError) {
      console.error("Error fetching employees:", requestError);
      setError(getErrorMessage(requestError, "Could not load employees."));
    } finally {
      setLoading(false);
    }
  }, []);

  const loadSummary = useCallback(async () => {
    try {
      const response = await axios.get(`${API_BASE_URL}/dashboard/summary`);
      setSummary(response.data);
    } catch (requestError) {
      console.error("Error fetching employee summary:", requestError);
    }
  }, []);

  useEffect(() => {
    loadEmployees();
    loadSummary();
  }, [loadEmployees, loadSummary]);

  const visibleEmployees = useMemo(() => {
    const query = search.trim().toLocaleLowerCase();
    if (!query) return employees;

    return employees.filter((employee) =>
      [employee.name, employee.email, employee.department, employee.jobTitle]
        .join(" ")
        .toLocaleLowerCase()
        .includes(query),
    );
  }, [employees, search]);

  const resetForm = () => {
    setForm(EMPTY_FORM);
    setEditingId(null);
    setEditingVersion(null);
  };

  const handleSubmit = async (event) => {
    event.preventDefault();
    setSaving(true);
    setError("");
    setNotice("");

    try {
      if (editingId === null) {
        await axios.post(API_BASE_URL, form);
        setNotice("Employee created.");
      } else {
        await axios.patch(`${API_BASE_URL}/${editingId}`, {
          ...form,
          expectedVersion: editingVersion,
        });
        setNotice("Employee updated.");
      }

      resetForm();
      await Promise.all([loadEmployees(), loadSummary()]);
    } catch (requestError) {
      console.error("Error saving employee:", requestError);
      if (requestError.response?.status === 409) {
        await loadEmployees();
      }
      setError(getErrorMessage(requestError, "Could not save employee."));
    } finally {
      setSaving(false);
    }
  };

  const startEditing = (employee) => {
    setEditingId(employee.id);
    setEditingVersion(employee.version);
    setForm({
      name: employee.name,
      email: employee.email,
      department: employee.department,
      jobTitle: employee.jobTitle,
    });
    setError("");
    setNotice("");
    window.scrollTo({ top: 0, behavior: "smooth" });
  };

  const handleDelete = async (employee) => {
    const confirmed = window.confirm(
      `Delete ${employee.name}? This cannot be undone.`,
    );
    if (!confirmed) return;

    setError("");
    setNotice("");
    try {
      await axios.delete(`${API_BASE_URL}/${employee.id}`);
      if (editingId === employee.id) resetForm();
      setNotice("Employee deleted.");
      await Promise.all([loadEmployees(), loadSummary()]);
    } catch (requestError) {
      console.error("Error deleting employee:", requestError);
      setError(getErrorMessage(requestError, "Could not delete employee."));
    }
  };

  const updateField = (event) => {
    const { name, value } = event.target;
    setForm((current) => ({ ...current, [name]: value }));
  };

  return (
    <main className="mx-auto max-w-6xl">
      <div className="flex flex-wrap items-end justify-between gap-4">
        <div>
          <p className="text-sm font-semibold uppercase tracking-wide text-blue-600">
            Directory
          </p>
          <h1 className="mt-1 text-3xl font-bold text-gray-900">Employees</h1>
          <p className="mt-2 text-gray-600">
            Create, view, update, and delete employee records.
          </p>
        </div>
        <button
          type="button"
          className="rounded-lg border border-gray-300 px-4 py-2 font-medium hover:bg-gray-50"
          onClick={() => {
            resetForm();
            setError("");
            setNotice("");
          }}
        >
          Add employee
        </button>
      </div>

      <section className="mt-6 grid gap-4 sm:grid-cols-2">
        <div className="rounded-xl border border-gray-200 bg-white p-5 shadow-sm">
          <p className="text-sm text-gray-500">Total employees</p>
          <p className="mt-1 text-3xl font-bold text-gray-900">
            {summary?.totalEmployees ?? "—"}
          </p>
        </div>
        <div className="rounded-xl border border-gray-200 bg-white p-5 shadow-sm">
          <p className="text-sm text-gray-500">Departments</p>
          <p className="mt-1 text-3xl font-bold text-gray-900">
            {summary?.departmentCount ?? "—"}
          </p>
        </div>
      </section>

      <section className="mt-6 rounded-xl border border-gray-200 bg-white p-5 shadow-sm">
        <h2 className="text-xl font-semibold text-gray-900">
          {editingId === null
            ? "Add an employee"
            : `Edit employee #${editingId}`}
        </h2>
        <form
          className="mt-4 grid gap-4 sm:grid-cols-2"
          onSubmit={handleSubmit}
        >
          <label className="grid gap-1 text-sm font-medium text-gray-700">
            Name
            <input
              className="rounded-lg border border-gray-300 px-3 py-2 font-normal outline-none focus:ring-2 focus:ring-blue-300"
              name="name"
              autoComplete="name"
              value={form.name}
              onChange={updateField}
              required
            />
          </label>
          <label className="grid gap-1 text-sm font-medium text-gray-700">
            Email
            <input
              className="rounded-lg border border-gray-300 px-3 py-2 font-normal outline-none focus:ring-2 focus:ring-blue-300"
              name="email"
              type="email"
              autoComplete="email"
              value={form.email}
              onChange={updateField}
              required
            />
          </label>
          <label className="grid gap-1 text-sm font-medium text-gray-700">
            Department
            <input
              className="rounded-lg border border-gray-300 px-3 py-2 font-normal outline-none focus:ring-2 focus:ring-blue-300"
              name="department"
              value={form.department}
              onChange={updateField}
              required
            />
          </label>
          <label className="grid gap-1 text-sm font-medium text-gray-700">
            Job title
            <input
              className="rounded-lg border border-gray-300 px-3 py-2 font-normal outline-none focus:ring-2 focus:ring-blue-300"
              name="jobTitle"
              value={form.jobTitle}
              onChange={updateField}
              required
            />
          </label>
          <div className="flex flex-wrap gap-3 sm:col-span-2">
            <button
              className="rounded-lg bg-blue-600 px-5 py-2 font-semibold text-white hover:bg-blue-700 disabled:cursor-not-allowed disabled:opacity-60"
              type="submit"
              disabled={saving}
            >
              {saving
                ? "Saving..."
                : editingId === null
                  ? "Create employee"
                  : "Save changes"}
            </button>
            {editingId !== null && (
              <button
                className="rounded-lg border border-gray-300 px-5 py-2 font-semibold hover:bg-gray-50"
                type="button"
                onClick={resetForm}
              >
                Cancel edit
              </button>
            )}
          </div>
        </form>
      </section>

      {error && (
        <p
          className="mt-4 rounded-lg bg-red-50 p-3 text-sm text-red-700"
          role="alert"
        >
          {error}
        </p>
      )}
      {notice && (
        <p
          className="mt-4 rounded-lg bg-green-50 p-3 text-sm text-green-700"
          role="status"
        >
          {notice}
        </p>
      )}

      <section className="mt-8">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h2 className="text-xl font-semibold text-gray-900">Employee list</h2>
          <input
            className="w-full max-w-sm rounded-lg border border-gray-300 px-3 py-2 outline-none focus:ring-2 focus:ring-blue-300"
            type="search"
            placeholder="Search employees..."
            aria-label="Search employees"
            value={search}
            onChange={(event) => setSearch(event.target.value)}
          />
        </div>

        {loading ? (
          <p className="py-8 text-center text-gray-500">Loading employees...</p>
        ) : visibleEmployees.length === 0 ? (
          <p className="py-8 text-center text-gray-500">
            {search
              ? "No employees match your search."
              : "No employees yet. Add one above."}
          </p>
        ) : (
          <div className="mt-4 overflow-x-auto rounded-xl border border-gray-200 bg-white shadow-sm">
            <table className="w-full min-w-[700px] border-collapse text-left">
              <thead className="bg-gray-50 text-sm text-gray-600">
                <tr>
                  <th className="px-4 py-3 font-semibold">Name</th>
                  <th className="px-4 py-3 font-semibold">Email</th>
                  <th className="px-4 py-3 font-semibold">Department</th>
                  <th className="px-4 py-3 font-semibold">Job title</th>
                  <th className="px-4 py-3 text-right font-semibold">
                    Actions
                  </th>
                </tr>
              </thead>
              <tbody className="divide-y divide-gray-100">
                {visibleEmployees.map((employee) => (
                  <tr key={employee.id} className="hover:bg-gray-50">
                    <td className="px-4 py-3 font-medium text-gray-900">
                      {employee.name}
                    </td>
                    <td className="px-4 py-3 text-gray-600">
                      {employee.email}
                    </td>
                    <td className="px-4 py-3 text-gray-600">
                      {employee.department}
                    </td>
                    <td className="px-4 py-3 text-gray-600">
                      {employee.jobTitle}
                    </td>
                    <td className="px-4 py-3">
                      <div className="flex justify-end gap-2">
                        <button
                          className="rounded-md border border-gray-300 px-3 py-1 text-sm hover:bg-gray-100"
                          type="button"
                          onClick={() => startEditing(employee)}
                        >
                          Edit
                        </button>
                        <button
                          className="rounded-md border border-red-200 px-3 py-1 text-sm text-red-700 hover:bg-red-50"
                          type="button"
                          onClick={() => handleDelete(employee)}
                        >
                          Delete
                        </button>
                      </div>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
      </section>
    </main>
  );
}
