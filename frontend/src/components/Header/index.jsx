import logo from '../../assets/image.png';

const Header = () => (
  <header className="flex items-center bg-blue-400 p-4 text-white">
    <img
      src={logo}
      alt=""
      className="mr-3 inline-block h-14 w-14 rounded-full"
    />
    <h1 className="text-2xl font-bold">Notes &amp; Employees</h1>
  </header>
);

export default Header;